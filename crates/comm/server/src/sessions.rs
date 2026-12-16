//! The table of sessions, and sending to them.

use std::cell::Cell;
use std::rc::Rc;

use orion_check::Principal;
use orion_msg_session::Roles;
use orion_types::Error;
use orion_wire::Body;
use orion_wire::body::encode_fields;
use orion_wire::frame::{self, FrameHeader};
use tokio::sync::Notify;

use crate::Limits;
use crate::fd::OwnedFd;
use crate::outbox::Outbox;

/// A session's number. It is never reused for another session while this process runs long
/// enough to matter: the slot is, the generation in the upper half is not.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SessionId(pub u32);

impl SessionId {
    const fn new(slot: usize, generation: u16) -> Self {
        Self(slot as u32 | (generation as u32) << 16)
    }

    const fn slot(self) -> usize {
        (self.0 & 0xFFFF) as usize
    }
}

/// What to do when a session's outbox has no room.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// The session cannot go on without this frame: an answer, a handle. With no room, the
    /// session is closed. It was not reading.
    Must,
    /// The frame is one of a stream and the next one supersedes it. With no room, it is
    /// dropped and counted.
    MayDrop,
    /// The frame is another session's request passed on: with no room it is not sent, and the
    /// session it was for goes on as it was. The caller tells the request's sender `Busy`, so
    /// one session's traffic never gets another dropped.
    Refuse,
}

/// Why the comm core ended a session. A session its own program closed has none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Dropped {
    /// It did not say hello in time.
    NoHello {
        /// How long it had, in milliseconds.
        limit_ms: u64,
    },
    /// Nothing was heard from it for the idle time.
    Quiet {
        /// How long it was quiet, in milliseconds.
        quiet_ms: u64,
        /// How long it may be, in milliseconds.
        limit_ms: u64,
    },
    /// Its connection failed while reading.
    ReadFailed(std::io::ErrorKind),
    /// A frame from it could not be read, or its hello could not.
    Damaged,
    /// It sent a frame only the comm core sends, or said hello twice.
    OutOfTurn {
        /// The kind of the frame.
        kind: u8,
    },
    /// Its hello was turned away.
    Rejected(orion_msg_session::RejectReason),
    /// It was not reading: a frame it had to have did not fit its outbox.
    OutboxFull {
        /// The kind of the frame.
        kind: u8,
        /// The frame's size, in bytes.
        frame: usize,
        /// How many bytes were waiting for it.
        waiting: usize,
        /// How many may wait.
        limit: usize,
    },
    /// It did not take a frame within the write deadline: its program was not reading.
    WriteStalled {
        /// The kind of the frame it did not take.
        kind: u8,
        /// How many bytes waited behind that frame.
        waiting: usize,
        /// The write deadline, in milliseconds.
        limit_ms: u64,
    },
    /// Its connection failed while it was being sent a frame.
    WriteFailed {
        /// The kind of the frame.
        kind: u8,
        /// The error.
        error: std::io::ErrorKind,
    },
    /// A request of its made a service panic.
    Panicked,
    /// A service ended it, and says why.
    Ended(&'static str),
}

impl std::fmt::Display for Dropped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoHello { limit_ms } => write!(f, "no hello within {limit_ms} ms"),
            Self::Quiet { quiet_ms, limit_ms } => write!(
                f,
                "quiet for {quiet_ms} ms, and the idle time is {limit_ms} ms: is its program \
                 still pumping the session?"
            ),
            Self::ReadFailed(kind) => write!(f, "its connection failed: {kind}"),
            Self::Damaged => f.write_str("a frame from it could not be read"),
            Self::OutOfTurn { kind } => {
                write!(f, "it sent a frame of kind {kind:#04x} out of turn")
            }
            Self::Rejected(reason) => write!(f, "its hello was turned away: {reason:?}"),
            Self::OutboxFull {
                kind,
                frame,
                waiting,
                limit,
            } => write!(
                f,
                "it was not reading: a frame of kind {kind:#04x} and {frame} bytes did not fit, \
                 with {waiting} of {limit} bytes waiting"
            ),
            Self::WriteStalled {
                kind,
                waiting,
                limit_ms,
            } => write!(
                f,
                "it did not take a frame of kind {kind:#04x} within {limit_ms} ms, with \
                 {waiting} bytes waiting behind it: is its program still reading?"
            ),
            Self::WriteFailed { kind, error } => write!(
                f,
                "its connection failed while it was sent a frame of kind {kind:#04x}: {error}"
            ),
            Self::Panicked => f.write_str("a request of its made a service panic"),
            Self::Ended(why) => f.write_str(why),
        }
    }
}

/// What the server knows about a session.
#[derive(Clone, Debug)]
pub struct SessionInfo {
    /// Its number.
    pub id: SessionId,
    /// Who the carrier says it is.
    pub principal: Principal,
    /// The name it gave in its hello, for logs and status.
    pub name: String,
    /// The roles it asked for.
    pub roles: Roles,
    /// The additive level its hello named: 0 if it named none.
    pub level: u16,
    /// The largest frame it takes.
    pub max_frame: u32,
    /// The largest frame its carrier takes, `u32::MAX` for no limit of its own.
    pub carries: u32,
    /// Whether descriptors can be sent to it.
    pub passes_descriptors: bool,
    /// Whether it has said hello.
    pub open: bool,
    /// Frames dropped because its outbox was full.
    pub dropped: u64,
    /// Whether it is a program on this board over a socket that reports a hang-up: never
    /// ended for being quiet.
    pub local: bool,
    /// Since when, in milliseconds on the server's clock, nothing has been heard from it for
    /// longer than the idle time. Only a local session stays to be seen like this.
    pub quiet_since: Option<u64>,
}

#[derive(Debug)]
pub(crate) struct Entry {
    pub(crate) info: SessionInfo,
    pub(crate) offers: Roles,
    pub(crate) outbox: Outbox,
    out_seq: u16,
    pub(crate) closing: bool,
    /// Its program closed its end: nothing more reaches it, and what it sent before it closed
    /// is still read and handled before the session is closed.
    pub(crate) gone: bool,
    /// Why the comm core is ending it: the first reason given.
    pub(crate) why: Option<Dropped>,
    /// Wakes the session's writer: something to send, or closing.
    pub(crate) wake: Rc<Notify>,
    /// Stops the session's reader.
    pub(crate) stop: Rc<Notify>,
    /// Armed by an outbound carrier only when this session's outbox blocked a sample, so
    /// `Comm::write` wakes the carrier when room frees up without spurious wakes on healthy frames.
    pub(crate) watch_drain: Rc<Cell<bool>>,
}

/// What the writer finds when it looks for the next frame.
pub(crate) enum Popped {
    Frame { more: bool },
    Empty,
    Closed,
}

enum Payload<'a> {
    Slice(&'a [u8]),
    SliceWithCrc(&'a [u8], frame::BodyCrc),
    Parts(&'a [u8], &'a [u8]),
    PartsWithCrc(&'a [u8], &'a [u8], frame::BodyCrc),
    Scratch,
}

/// Every session. A service reaches other sessions through this.
#[derive(Debug)]
pub struct Sessions {
    slots: Vec<Option<Entry>>,
    generations: Vec<u16>,
    live: u32,
    pub(crate) limits: Limits,
    scratch: Vec<u8>,
    /// Requests that made a service panic: each cost its session, and no other.
    panics: u64,
}

impl Sessions {
    /// How many requests have made a service panic since the comm core started. Each was
    /// contained: its session was dropped and the rest went on.
    #[must_use]
    pub const fn panics(&self) -> u64 {
        self.panics
    }

    /// How much may wait to be sent to one session (`comm.outbox_bytes`): a service that
    /// passes a stream on keeps what it has on the way under it.
    #[must_use]
    pub const fn outbox_bytes(&self) -> u32 {
        self.limits.outbox_bytes
    }

    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            slots: Vec::new(),
            generations: Vec::new(),
            live: 0,
            limits,
            scratch: vec![0; limits.max_frame as usize + 8],
            panics: 0,
        }
    }

    /// How many sessions there are.
    #[must_use]
    pub const fn len(&self) -> u32 {
        self.live
    }

    /// Whether there are none.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.live == 0
    }

    /// What is known about `session`, if it is still there.
    #[must_use]
    pub fn get(&self, session: SessionId) -> Option<&SessionInfo> {
        self.entry(session).map(|entry| &entry.info)
    }

    /// Every session that has said hello.
    pub fn iter(&self) -> impl Iterator<Item = &SessionInfo> {
        self.slots
            .iter()
            .flatten()
            .map(|entry| &entry.info)
            .filter(|info| info.open)
    }

    pub(crate) fn entry(&self, session: SessionId) -> Option<&Entry> {
        self.slots
            .get(session.slot())?
            .as_ref()
            .filter(|entry| entry.info.id == session)
    }

    pub(crate) fn entry_mut(&mut self, session: SessionId) -> Option<&mut Entry> {
        self.slots
            .get_mut(session.slot())?
            .as_mut()
            .filter(|entry| entry.info.id == session)
    }

    pub(crate) fn open(
        &mut self,
        principal: Principal,
        offers: Roles,
        passes_descriptors: bool,
        local: bool,
        carries: Option<u32>,
    ) -> Option<SessionId> {
        if self.live >= self.limits.max_sessions {
            return None;
        }
        let slot = match self.slots.iter().position(Option::is_none) {
            Some(slot) => slot,
            None => {
                self.slots.push(None);
                self.generations.push(0);
                self.slots.len() - 1
            }
        };
        self.generations[slot] = self.generations[slot].wrapping_add(1);
        let id = SessionId::new(slot, self.generations[slot]);
        self.slots[slot] = Some(Entry {
            info: SessionInfo {
                id,
                principal,
                name: String::new(),
                roles: Roles(0),
                level: 0,
                max_frame: carries.map_or(self.limits.max_frame, |carries| {
                    carries.min(self.limits.max_frame)
                }),
                carries: carries.unwrap_or(u32::MAX),
                passes_descriptors,
                open: false,
                dropped: 0,
                local,
                quiet_since: None,
            },
            offers,
            outbox: Outbox::default(),
            out_seq: 0,
            closing: false,
            gone: false,
            why: None,
            wake: Rc::new(Notify::new()),
            stop: Rc::new(Notify::new()),
            watch_drain: Rc::new(Cell::new(false)),
        });
        self.live += 1;
        Some(id)
    }

    pub(crate) fn remove(&mut self, session: SessionId) -> bool {
        if self.entry(session).is_none() {
            return false;
        }
        self.slots[session.slot()] = None;
        self.live -= 1;
        true
    }

    /// Sends `body` to `session`.
    ///
    /// # Errors
    ///
    /// - [`Error::NotFound`]: the session is gone.
    /// - [`Error::BufferTooSmall`]: the frame is larger than the session takes.
    /// - [`Error::Busy`]: its outbox is full. With [`Delivery::Must`] the session is now
    ///   closing.
    pub fn send<B: Body>(
        &mut self,
        session: SessionId,
        body: &B,
        delivery: Delivery,
    ) -> Result<(), Error> {
        self.send_with_fds(session, body, [], delivery)
    }

    /// Sends `body` to `session` with descriptors attached. They are closed here once sent, or
    /// if the frame can't be queued.
    ///
    /// # Errors
    ///
    /// As [`Sessions::send`], and [`Error::Unsupported`] if descriptors can't travel to that
    /// session.
    pub fn send_with_fds<B: Body>(
        &mut self,
        session: SessionId,
        body: &B,
        fds: impl IntoIterator<Item = OwnedFd>,
        delivery: Delivery,
    ) -> Result<(), Error> {
        // Only the encoding is of `B`: the rest is one copy, not one for each kind of body.
        self.send_encoded(
            session,
            B::KIND,
            &|out: &mut [u8]| encode_fields(body, out),
            fds,
            delivery,
        )
    }

    /// Encodes a body with `encode` directly into `self.scratch`'s payload area, then frames
    /// and queues it in place with zero extra payload copy.
    fn send_encoded(
        &mut self,
        session: SessionId,
        kind: u8,
        encode: &dyn Fn(&mut [u8]) -> Result<usize, Error>,
        fds: impl IntoIterator<Item = OwnedFd>,
        delivery: Delivery,
    ) -> Result<(), Error> {
        let Some(entry) = self
            .slots
            .get(session.slot())
            .and_then(Option::as_ref)
            .filter(|entry| entry.info.id == session && !entry.closing)
        else {
            return Err(Error::NotFound);
        };
        if entry.gone {
            return Ok(());
        }
        // Fast-fail before serializing if the outbox is already full for a droppable/refusable
        // frame (still let `Delivery::Must` report exact frame size in `Dropped::OutboxFull`).
        if delivery != Delivery::Must
            && entry.outbox.pending() + frame::FRAME_OVERHEAD > self.limits.outbox_bytes as usize
        {
            return self.finish_send(session, kind, Payload::Slice(&[]), 0, fds, delivery);
        }
        let payload_len = encode(frame::payload_area(&mut self.scratch))?;
        self.finish_send(session, kind, Payload::Scratch, payload_len, fds, delivery)
    }

    /// Sends a frame of `kind` whose payload is already encoded: a body passed on as it came.
    ///
    /// # Errors
    ///
    /// As [`Sessions::send_with_fds`].
    pub fn send_frame(
        &mut self,
        session: SessionId,
        kind: u8,
        payload: &[u8],
        fds: impl IntoIterator<Item = OwnedFd>,
        delivery: Delivery,
    ) -> Result<(), Error> {
        self.finish_send(
            session,
            kind,
            Payload::Slice(payload),
            payload.len(),
            fds,
            delivery,
        )
    }

    /// Sends a frame of `kind` whose encoded body is `prefix` followed by `tail`, framing
    /// directly into the session's outbox without an intermediate scratch copy.
    ///
    /// # Errors
    ///
    /// As [`Sessions::send_with_fds`].
    pub fn send_frame_parts(
        &mut self,
        session: SessionId,
        kind: u8,
        prefix: &[u8],
        tail: &[u8],
        fds: impl IntoIterator<Item = OwnedFd>,
        delivery: Delivery,
    ) -> Result<(), Error> {
        let Some(payload_len) = prefix.len().checked_add(tail.len()) else {
            return Err(Error::BufferTooSmall);
        };
        self.finish_send(
            session,
            kind,
            Payload::Parts(prefix, tail),
            payload_len,
            fds,
            delivery,
        )
    }

    /// As [`Sessions::send_frame`], deriving the frame trailer from a precomputed
    /// [`frame::BodyCrc`] in O(log N) time instead of rehashing `payload` per subscriber.
    ///
    /// # Errors
    ///
    /// As [`Sessions::send_with_fds`], and [`Error::Malformed`] if `body_crc.len()` does not
    /// match `payload.len()`.
    pub fn send_frame_with_body_crc(
        &mut self,
        session: SessionId,
        kind: u8,
        payload: &[u8],
        body_crc: frame::BodyCrc,
        fds: impl IntoIterator<Item = OwnedFd>,
        delivery: Delivery,
    ) -> Result<(), Error> {
        if body_crc.len() != payload.len() {
            return Err(Error::Malformed);
        }
        self.finish_send(
            session,
            kind,
            Payload::SliceWithCrc(payload, body_crc),
            payload.len(),
            fds,
            delivery,
        )
    }

    /// As [`Sessions::send_frame_parts`], deriving the frame trailer from a precomputed
    /// [`frame::BodyCrc`] in O(log N) time instead of rehashing `prefix` + `tail` per subscriber.
    ///
    /// # Errors
    ///
    /// As [`Sessions::send_with_fds`], and [`Error::Malformed`] if `body_crc.len()` does not
    /// match `prefix.len() + tail.len()`.
    #[allow(clippy::too_many_arguments)]
    pub fn send_frame_parts_with_body_crc(
        &mut self,
        session: SessionId,
        kind: u8,
        prefix: &[u8],
        tail: &[u8],
        body_crc: frame::BodyCrc,
        fds: impl IntoIterator<Item = OwnedFd>,
        delivery: Delivery,
    ) -> Result<(), Error> {
        let Some(payload_len) = prefix.len().checked_add(tail.len()) else {
            return Err(Error::BufferTooSmall);
        };
        if body_crc.len() != payload_len {
            return Err(Error::Malformed);
        }
        self.finish_send(
            session,
            kind,
            Payload::PartsWithCrc(prefix, tail, body_crc),
            payload_len,
            fds,
            delivery,
        )
    }

    fn finish_send(
        &mut self,
        session: SessionId,
        kind: u8,
        payload: Payload<'_>,
        payload_len: usize,
        fds: impl IntoIterator<Item = OwnedFd>,
        delivery: Delivery,
    ) -> Result<(), Error> {
        let limit = self.limits.outbox_bytes as usize;
        let Some(entry) = self
            .slots
            .get_mut(session.slot())
            .and_then(Option::as_mut)
            .filter(|entry| entry.info.id == session && !entry.closing)
        else {
            return Err(Error::NotFound);
        };
        if entry.gone {
            // As a frame written a moment before the program closed: it reaches nobody, and
            // the session's end says so once what the program sent last is handled.
            return Ok(());
        }
        let mut fds = fds.into_iter().peekable();
        if fds.peek().is_some() && !entry.info.passes_descriptors {
            return Err(Error::Unsupported);
        }
        let Some(len) = payload_len.checked_add(frame::FRAME_OVERHEAD) else {
            return Err(Error::BufferTooSmall);
        };
        if len > entry.info.max_frame as usize || len > self.scratch.len() {
            return Err(Error::BufferTooSmall);
        }
        // Check outbox room before computing CRC-32C so dropped frames pay zero checksum work.
        if entry.outbox.pending() + len > limit {
            match delivery {
                Delivery::MayDrop => entry.info.dropped += 1,
                Delivery::Refuse => {}
                Delivery::Must => {
                    entry.why.get_or_insert(Dropped::OutboxFull {
                        kind,
                        frame: len,
                        waiting: entry.outbox.pending(),
                        limit,
                    });
                    entry.closing = true;
                    entry.stop.notify_one();
                }
            }
            entry.wake.notify_one();
            return Err(Error::Busy);
        }
        let header = FrameHeader::new(kind, entry.out_seq);
        let was_empty = entry.outbox.is_empty();
        match payload {
            Payload::Slice(bytes) => {
                entry
                    .outbox
                    .push_frame(header, bytes, fds, limit)
                    .map_err(|()| Error::BufferTooSmall)?;
            }
            Payload::SliceWithCrc(bytes, body_crc) => {
                let crc = frame::crc32c_frame_with_body_crc(header, body_crc);
                entry
                    .outbox
                    .push_frame_with_crc(header, bytes, crc, fds, limit)
                    .map_err(|()| Error::BufferTooSmall)?;
            }
            Payload::Parts(prefix, tail) => {
                entry
                    .outbox
                    .push_frame_parts(header, prefix, tail, fds, limit)
                    .map_err(|()| Error::BufferTooSmall)?;
            }
            Payload::PartsWithCrc(prefix, tail, body_crc) => {
                let crc = frame::crc32c_frame_with_body_crc(header, body_crc);
                entry
                    .outbox
                    .push_frame_parts_with_crc(header, prefix, tail, crc, fds, limit)
                    .map_err(|()| Error::BufferTooSmall)?;
            }
            Payload::Scratch => {
                let encoded = frame::encode_in_place(header, payload_len, &mut self.scratch)
                    .map_err(|_| Error::BufferTooSmall)?;
                let _ = entry.outbox.push(&self.scratch[..encoded], fds, limit);
            }
        }
        entry.out_seq = entry.out_seq.wrapping_add(1);
        if was_empty {
            entry.wake.notify_one();
        }
        Ok(())
    }

    /// Closes `session`: what is already queued for it is still sent, then its connection is
    /// dropped.
    pub fn close(&mut self, session: SessionId) {
        self.end(session, None);
    }

    /// Closes `session` as [`Sessions::close`] does, and has the log say `why`.
    pub fn close_because(&mut self, session: SessionId, why: &'static str) {
        self.end(session, Some(Dropped::Ended(why)));
    }

    /// Notes why `session` is being ended, unless a reason was given already.
    pub(crate) fn dropped(&mut self, session: SessionId, why: Dropped) {
        if why == Dropped::Panicked {
            self.panics += 1;
        }
        if let Some(entry) = self.entry_mut(session) {
            entry.why.get_or_insert(why);
        }
    }

    /// `session`'s program closed its end, as a write to it found: its reader is stopped, and
    /// handles what is already there from it before the session is closed.
    pub(crate) fn gone(&mut self, session: SessionId, why: Dropped) {
        if let Some(entry) = self.entry_mut(session) {
            entry.why.get_or_insert(why);
            entry.gone = true;
            entry.stop.notify_one();
        }
    }

    /// Whether `session`'s program closed its end.
    pub(crate) fn is_gone(&self, session: SessionId) -> bool {
        self.entry(session).is_some_and(|entry| entry.gone)
    }

    pub(crate) fn end(&mut self, session: SessionId, why: Option<Dropped>) {
        if let Some(entry) = self.entry_mut(session) {
            if let Some(why) = why {
                entry.why.get_or_insert(why);
            }
            entry.closing = true;
            entry.wake.notify_one();
            entry.stop.notify_one();
        }
    }

    /// How many bytes wait to be sent to `session`.
    #[must_use]
    pub fn pending(&self, session: SessionId) -> usize {
        self.entry(session)
            .map_or(0, |entry| entry.outbox.pending())
    }

    /// Asks [`crate::Comm::outbox_drained`] to be notified once `session`'s writer sends a frame.
    pub fn watch_drain(&mut self, session: SessionId) {
        if let Some(entry) = self.entry(session) {
            entry.watch_drain.set(true);
        }
    }

    pub(crate) fn pop(
        &mut self,
        session: SessionId,
        frame: &mut Vec<u8>,
        fds: &mut Vec<OwnedFd>,
    ) -> Popped {
        let Some(entry) = self.entry_mut(session) else {
            return Popped::Closed;
        };
        if entry.outbox.pop(frame, fds) {
            Popped::Frame {
                more: entry.outbox.pending() > 0,
            }
        } else if entry.closing {
            Popped::Closed
        } else {
            Popped::Empty
        }
    }
}
