//! Links over USB.
//!
//! **The comm core never opens hardware.** The program that owns the board's hardware finds
//! the USB device or sets up the gadget function, opens it, and hands the open descriptors to
//! the comm core over the board's socket, in a `LinkOffer`. From then on the link is a byte
//! stream like a serial port's, carried by `orion_link_serial::StreamCarrier`.
//!
//! A handle is one of:
//!
//! - **a stream**: one descriptor that can be waited on and carries bytes both ways. A gadget's
//!   serial function, a serial port over USB that is already open, a socket.
//! - **endpoints**: two descriptors that block, one to read and one to write, and optionally a
//!   third that says when the offerer wants them back. A gadget function's bulk endpoints. A
//!   thread sits in each, so nothing is polled. The host going away (`ESHUTDOWN`, `EAGAIN`,
//!   `EIO`), or any other error, lets every one of them go, so the gadget's function can be
//!   reset; the link waits for the next offer, made once the function is back.
//! - **a device** (feature `bulk`): a USB device's descriptor with the interface and the two
//!   bulk endpoints to use.
//!
//! A link waits for its handle and costs nothing until one is offered. When a new one is
//! offered for a link that has one, the device was unplugged and is back, so the old stream
//! ends and the link goes on over the new.

#![cfg_attr(not(test), deny(clippy::unwrap_used))]
#![cfg(target_os = "linux")]

mod blocking;
#[cfg(feature = "bulk")]
mod bulk;
mod stream;

use std::cell::{Cell, RefCell};
use std::io;
use std::os::fd::OwnedFd;
use std::rc::Rc;

use orion_link_serial::Open;
use orion_msg_session::{LinkOffer, LinkTaken, LinkTransport};
use orion_server::{Admits, Checked, Cx, Error, Incoming, Policy, Principal, Service, What};
use orion_wire::{FrameView, kind};
use tokio::sync::Notify;
use tracing::{info, warn};

pub use stream::UsbStream;

use crate::blocking::Reader;

/// What ends a stream when its link is offered another handle.
#[derive(Debug, Default)]
pub(crate) struct Ended {
    pub(crate) ended: Cell<bool>,
    pub(crate) wake: Notify,
}

struct Slot {
    name: String,
    /// The handle waiting to be taken by the link.
    offered: Option<UsbStream>,
    /// Told when a handle is offered.
    arrived: Rc<Notify>,
    /// The stream the link is running over now, and its reading side if a thread reads it.
    current: Option<(Rc<Ended>, Option<Reader>)>,
}

/// `next` takes over from `old`, if both are read by threads.
fn hand_over(old: Option<&Reader>, next: &UsbStream) {
    if let (Some(old), Some(next)) = (old, next.reader()) {
        old.hand_to(&next);
    }
}

/// The USB links of a comm core, and where their handles arrive.
#[derive(Clone, Default)]
pub struct UsbLinks {
    slots: Rc<RefCell<Vec<Slot>>>,
    /// Told of a link made for a name root offered, if links are made for any name.
    any_name: Rc<RefCell<Option<NewLink>>>,
}

/// What is told of a link made for a name that was offered: it is to be served.
type NewLink = Box<dyn Fn(&str, UsbLink)>;

impl std::fmt::Debug for UsbLinks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UsbLinks({})", self.slots.borrow().len())
    }
}

impl UsbLinks {
    /// No links yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The link `name`: what to give `StreamCarrier::new` so the link runs over whatever is
    /// offered for that name.
    #[must_use]
    pub fn link(&self, name: &str) -> UsbLink {
        let mut slots = self.slots.borrow_mut();
        let arrived = match slots.iter().find(|slot| slot.name == name) {
            Some(slot) => slot.arrived.clone(),
            None => {
                let arrived = Rc::new(Notify::new());
                slots.push(Slot {
                    name: name.to_owned(),
                    offered: None,
                    arrived: arrived.clone(),
                    current: None,
                });
                arrived
            }
        };
        UsbLink {
            links: self.clone(),
            name: name.to_owned(),
            arrived,
        }
    }

    /// The service that takes `LinkOffer`. Add it to the comm core.
    #[must_use]
    pub fn service(&self) -> UsbLinkService {
        UsbLinkService(self.clone())
    }

    /// Makes a link for any name root offers a handle for, and tells `serve` of it. For a
    /// comm core that has no list of links to go by: recovery with neither settings nor a
    /// record of the last good start. Only root: anyone else may offer only a named link.
    pub fn any_name(&self, serve: impl Fn(&str, UsbLink) + 'static) {
        *self.any_name.borrow_mut() = Some(Box::new(serve));
    }

    /// Checks whether `name` can accept an offered handle before opening descriptors or spawning
    /// endpoint threads.
    fn can_offer(&self, name: &str, root: bool) -> Result<(), (Error, String)> {
        let slots = self.slots.borrow();
        if slots.iter().any(|slot| slot.name == name) || (root && self.any_name.borrow().is_some())
        {
            return Ok(());
        }
        let known: Vec<&str> = slots.iter().map(|slot| slot.name.as_str()).collect();
        let known = if known.is_empty() {
            "none".to_owned()
        } else {
            known.join(", ")
        };
        warn!(link = name, known = %known, "a handle offered for a link this board does not have");
        Err((
            Error::NotFound,
            format!("no USB link named {name} here; known: {known}"),
        ))
    }

    /// Gives the link `name` the handle `stream`. A name with no link is refused `not found`,
    /// with words that name the links there are.
    fn offer(&self, name: &str, stream: UsbStream, root: bool) -> Result<(), (Error, String)> {
        self.can_offer(name, root)?;
        let known = self.slots.borrow().iter().any(|slot| slot.name == name);
        if !known
            && root
            && let Some(serve) = &*self.any_name.borrow()
        {
            info!(link = name, "a link made for the name offered");
            serve(name, self.link(name));
        }
        let mut slots = self.slots.borrow_mut();
        let Some(slot) = slots.iter_mut().find(|slot| slot.name == name) else {
            return Err((
                Error::NotFound,
                format!("no USB link named {name} here; known: none"),
            ));
        };
        // The device this link ran over is gone: its stream ends, and the link takes this one.
        // A thread still reading the old one hands on what it reads: the same endpoint may
        // have been offered again, and the host's next bytes may come to that thread.
        if let Some((ended, reader)) = slot.current.take() {
            hand_over(reader.as_ref(), &stream);
            ended.ended.set(true);
            ended.wake.notify_waiters();
        }
        // One offered and never taken is let go the same way.
        if let Some(waiting) = slot.offered.take() {
            hand_over(waiting.reader().as_ref(), &stream);
        }
        slot.offered = Some(stream);
        slot.arrived.notify_one();
        Ok(())
    }
}

/// One USB link, waiting for its handle.
pub struct UsbLink {
    links: UsbLinks,
    name: String,
    arrived: Rc<Notify>,
}

impl std::fmt::Debug for UsbLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UsbLink({})", self.name)
    }
}

impl Open for UsbLink {
    type Stream = UsbStream;

    async fn open(&mut self) -> io::Result<UsbStream> {
        loop {
            {
                let mut slots = self.links.slots.borrow_mut();
                if let Some(slot) = slots.iter_mut().find(|slot| slot.name == self.name)
                    && let Some(stream) = slot.offered.take()
                {
                    slot.current = Some((stream.ended(), stream.reader()));
                    return Ok(stream);
                }
            }
            // Nothing to open: the hardware is someone else's. Sleep until it is handed over.
            self.arrived.notified().await;
        }
    }

    fn describe(&self) -> String {
        format!("usb link {}", self.name)
    }
}

/// Takes `LinkOffer` from a program on the board.
#[derive(Debug)]
pub struct UsbLinkService(UsbLinks);

impl Service for UsbLinkService {
    fn kinds(&self) -> &'static [u8] {
        &[kind::LINK_OFFER]
    }

    fn asks<'a>(&self, _frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        // Handing over a device is giving a way in. Only a program on the board may, and the
        // socket's permissions decide which.
        Ok((What::Write("links"), Policy::new(Admits::LOCAL)))
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let mut incoming = request.into_inner();
        let fds: Vec<OwnedFd> = (0..incoming.fds())
            .filter_map(|index| incoming.take_fd(index))
            .collect();
        let offer: LinkOffer<'_> = incoming.body()?;
        // Validate transport and descriptor count before checking link name or opening handles.
        match (offer.transport, fds.len()) {
            (LinkTransport::Stream, 1) | (LinkTransport::Endpoints, 2 | 3) => {}
            #[cfg(feature = "bulk")]
            (LinkTransport::Bulk, 1) => {}
            #[cfg(not(feature = "bulk"))]
            (LinkTransport::Bulk, 1) => return Err(Error::Unsupported),
            (LinkTransport::Unknown(_), _) => return Err(Error::Unsupported),
            _ => return Err(Error::Malformed),
        }
        let root = matches!(cx.caller().principal, Principal::Local { uid: 0, .. });
        if let Err((error, words)) = self.0.can_offer(offer.link, root) {
            return cx.refuse(error, &words);
        }
        let stream = match (offer.transport, fds.len()) {
            (LinkTransport::Stream, 1) => UsbStream::polled(fds),
            (LinkTransport::Endpoints, 2 | 3) => UsbStream::endpoints(fds),
            #[cfg(feature = "bulk")]
            (LinkTransport::Bulk, 1) => {
                UsbStream::bulk(fds, offer.interface, offer.endpoint_in, offer.endpoint_out)
            }
            _ => unreachable!("transport and descriptor count validated above"),
        };
        let stream = stream.map_err(|error| {
            warn!(link = offer.link, %error, "an offered handle could not be used");
            Error::Malformed
        })?;
        if let Err((error, words)) = self.0.offer(offer.link, stream, root) {
            return cx.refuse(error, &words);
        }
        info!(link = offer.link, transport = ?offer.transport, "link handle taken");
        cx.reply(&LinkTaken {
            request_seq: cx.request_seq(),
        })
    }

    fn quiet(
        &mut self,
        _session: orion_server::SessionId,
        _quiet_ms: u64,
        _sessions: &mut orion_server::Sessions,
    ) {
    }
}
