//! The session: hello until welcomed, pings, noticing a host that is gone, and the one
//! frame at a time that goes out.

use orion_msg_session::{RejectReason, Roles};
use orion_wire::frame::{self, FRAME_OVERHEAD, FrameHeader};
use orion_wire::packet::SegmenterState;
use orion_wire::socket::LENGTH_LEN;
use orion_wire::stream::EncoderState;
use orion_wire::{FrameView, SegmentMtu, Segmenter, StreamEncoder, kind};

use crate::codec::{Reader, Writer};

/// The longest name a device may have.
pub const NAME_MAX: usize = 48;
/// Room for the session's own frames: a hello with the longest name is the longest.
const CONTROL: usize = FRAME_OVERHEAD + NAME_MAX + 16;
/// How many events wait to be read.
const EVENTS: usize = 4;
/// The longest name of a host that is kept.
const NODE_MAX: usize = 32;

/// Who a device is, and its timing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeviceConfig {
    /// Its name, up to [`NAME_MAX`] bytes: for the host's log. The host knows a device by
    /// the link it is on.
    pub name: &'static str,
    /// What roles the hello asks for. Defaults to [`Roles::DEVICE`].
    pub roles: Roles,
    /// How long between hellos while nobody answers. It does not grow.
    pub hello_ms: u32,
    /// How long a host that said no is left alone.
    pub rejected_ms: u32,
    /// How many heartbeats of silence mean the host is gone.
    pub missed_heartbeats: u32,
}

impl DeviceConfig {
    /// A device called `name`, with timing that suits links from a slow UART to CAN FD.
    #[must_use]
    pub const fn new(name: &'static str) -> Self {
        Self {
            name,
            roles: Roles::DEVICE,
            hello_ms: 250,
            rejected_ms: 5_000,
            missed_heartbeats: 3,
        }
    }

    /// A client called `name`, asking for [`Roles::CLIENT`] (for example over `orion+tcp`).
    #[must_use]
    pub const fn client(name: &'static str) -> Self {
        Self {
            roles: Roles::CLIENT,
            ..Self::new(name)
        }
    }
}

/// Where the session is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    /// Saying hello until the host answers.
    Connecting,
    /// Told no: waiting before saying hello again.
    Rejected,
    /// In a session.
    Connected,
}

/// Something the firmware should know of. Small, and read with [`Link::next_event`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    /// The host took the device. Whatever the host is to know (topics, actions) is said
    /// again now: a session starts with nothing.
    Connected {
        /// The session's number.
        session: u32,
    },
    /// The session ended: the host went quiet. Hello is being said again.
    Disconnected,
    /// The host said no, and why. Hello is said again after a while.
    Rejected(RejectReason),
}

/// Why a frame was not taken to be sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    /// There is no session.
    NotConnected,
    /// The frame before it has not gone out yet. Try again after the port has been fed.
    Busy,
    /// It is longer than the send buffer, or than the host takes.
    TooLarge,
}

/// Which buffer is going out, and how far it has got.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Sending {
    Nothing,
    Fresh { own: bool },
    Stream { own: bool, at: EncoderState },
    Packet { own: bool, at: SegmenterState },
    Socket { own: bool, at: usize },
}

/// Whether the wrapping counter `now` has reached `at`.
const fn reached(now: u32, at: u32) -> bool {
    now.wrapping_sub(at) < u32::MAX / 2
}

/// The session of one device, and its way out. `TX` is the longest frame it sends.
#[derive(Debug)]
pub struct Link<const TX: usize> {
    config: DeviceConfig,
    /// The longest frame this device takes, said in hello.
    rx_max: u32,
    state: State,
    session: u32,
    heartbeat_ms: u32,
    /// The longest frame the host takes, once it has said.
    max_frame: usize,
    node: [u8; NODE_MAX],
    node_len: u8,
    seq: u16,
    /// Whether `poll` has been called: the counter starts wherever the port's does.
    started: bool,
    /// Set when a frame arrives, by code that has no clock, and read by `poll`.
    heard: bool,
    /// Set by a reject, for `poll` to start the wait from.
    turned_away: bool,
    /// Set by a welcome, for `poll` to send the first ping from.
    welcomed: bool,
    /// The host has no session for this one: it ended there while this side went on.
    no_session: bool,
    last_heard: u32,
    /// When the next hello, or the next ping, is due.
    next_at: u32,
    events: [Option<Event>; EVENTS],
    /// The session's own frame waiting to go, if `own_len` is not zero.
    /// Extra `LENGTH_LEN` bytes (only when socket adapters are compiled in) let socket
    /// transports prepend the 4-byte length in place.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) own: [u8; LENGTH_LEN + CONTROL],
    #[cfg(not(any(feature = "embedded-io", feature = "embedded-io-async")))]
    pub(crate) own: [u8; CONTROL],
    pub(crate) own_len: u8,
    /// A pong owed to the host, sent when the session's buffer is free.
    owed_pong: Option<u64>,
    /// The frame from above waiting to go, if `out_len` is not zero.
    pub(crate) out: [u8; TX],
    pub(crate) out_len: usize,
    /// Whether this link serves a length-prefixed socket transport.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) socket_prefix: bool,
    /// Whether `self.out` currently holds `[u32 LE len][frame]` starting at index 0.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) out_prefixed: bool,
    pub(crate) sending: Sending,
    /// A delimiter goes on a byte stream before the next frame: the device started, or a
    /// session ended. What the device printed before it (boot text, a panic) is then a packet
    /// of its own, and the hello after it decodes the first time.
    lead: bool,
    /// Attempts rejected with `SendError::Busy` (tracked only with embedded-io adapters).
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) busy_drops: u32,
}

impl<const TX: usize> Link<TX> {
    pub(crate) const fn new(config: DeviceConfig, rx_max: usize) -> Self {
        Self {
            config,
            rx_max: rx_max as u32,
            state: State::Connecting,
            session: 0,
            heartbeat_ms: 0,
            max_frame: 0,
            node: [0; NODE_MAX],
            node_len: 0,
            seq: 0,
            started: false,
            heard: false,
            turned_away: false,
            welcomed: false,
            no_session: false,
            last_heard: 0,
            next_at: 0,
            events: [None; EVENTS],
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            own: [0; LENGTH_LEN + CONTROL],
            #[cfg(not(any(feature = "embedded-io", feature = "embedded-io-async")))]
            own: [0; CONTROL],
            own_len: 0,
            owed_pong: None,
            out: [0; TX],
            out_len: 0,
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            socket_prefix: false,
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            out_prefixed: false,
            sending: Sending::Nothing,
            lead: true,
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            busy_drops: 0,
        }
    }

    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) const fn new_socket(config: DeviceConfig, rx_max: usize) -> Self {
        let mut link = Self::new(config, rx_max);
        link.socket_prefix = true;
        link
    }

    #[inline]
    pub(crate) fn own_frame_bytes(&self) -> Option<&[u8]> {
        let len = usize::from(self.own_len);
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        if self.socket_prefix {
            return self.own.get(LENGTH_LEN..LENGTH_LEN + len);
        }
        self.own.get(..len)
    }

    #[inline]
    pub(crate) fn out_frame_bytes(&self) -> Option<&[u8]> {
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        if self.out_prefixed {
            return self.out.get(LENGTH_LEN..LENGTH_LEN + self.out_len);
        }
        self.out.get(..self.out_len)
    }

    /// Where the session is.
    #[must_use]
    pub const fn state(&self) -> State {
        self.state
    }

    /// The session's number, in a session.
    #[must_use]
    pub const fn session(&self) -> Option<u32> {
        match self.state {
            State::Connected => Some(self.session),
            _ => None,
        }
    }

    /// The name of the host, in a session, as its bytes. Cut short if it is longer than
    /// 32 bytes.
    #[must_use]
    pub fn node(&self) -> &[u8] {
        self.node
            .get(..usize::from(self.node_len))
            .unwrap_or_default()
    }

    /// The longest frame that can be sent now: the smaller of the send buffer and what the
    /// host takes.
    #[must_use]
    pub const fn max_frame(&self) -> usize {
        if self.max_frame < TX {
            self.max_frame
        } else {
            TX
        }
    }

    /// The longest frame this device can receive in this session: the smaller of its receive
    /// buffer and what the host agreed to in `Welcome` (or its receive buffer before welcome).
    #[must_use]
    pub const fn rx_max(&self) -> usize {
        let rx = self.rx_max as usize;
        if matches!(self.state, State::Connected) && self.max_frame < rx {
            self.max_frame
        } else {
            rx
        }
    }

    /// Whether [`Link::send_with`] would take a frame now.
    #[must_use]
    pub const fn is_free(&self) -> bool {
        matches!(self.state, State::Connected) && self.out_len == 0
    }

    /// The next thing the firmware should know of.
    pub fn next_event(&mut self) -> Option<Event> {
        let event = self.events[0].take()?;
        self.events[0] = self.events[1].take();
        self.events[1] = self.events[2].take();
        self.events[2] = self.events[3].take();
        Some(event)
    }

    fn emit(&mut self, event: Event) {
        match self.events.iter_mut().find(|slot| slot.is_none()) {
            Some(slot) => *slot = Some(event),
            // Full: the newest is what matters. Where the session is can always be asked.
            None => {
                if let Some(last) = self.events.last_mut() {
                    *last = Some(event);
                }
            }
        }
    }

    fn next_seq(&mut self) -> u16 {
        self.seq = self.seq.wrapping_add(1);
        self.seq
    }

    /// Puts one of the session's own frames in its buffer: `kind`, with the fields
    /// `write` writes. Whether there was room: a frame of the session's that is still
    /// going out is not written over.
    fn stage_own(&mut self, kind: u8, write: impl FnOnce(&mut Writer<'_>)) -> bool {
        if self.own_len != 0 {
            return false;
        }
        let used = {
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            let dst = if self.socket_prefix {
                self.own.get_mut(LENGTH_LEN..).unwrap_or_default()
            } else {
                self.own.get_mut(..CONTROL).unwrap_or_default()
            };
            #[cfg(not(any(feature = "embedded-io", feature = "embedded-io-async")))]
            let dst = &mut self.own[..];
            let mut writer = Writer::new(frame::payload_area(dst));
            write(&mut writer);
            let Some(used) = writer.finish() else {
                return false;
            };
            used
        };
        self.finish_own(kind, used)
    }

    /// Non-generic epilogue shared by all [`Link::stage_own`] callsites to avoid
    /// monomorphizing frame encoding three times on microcontrollers.
    fn finish_own(&mut self, kind: u8, used: usize) -> bool {
        let seq = self.next_seq();
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        let socket_prefix = self.socket_prefix;
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        let dst = if socket_prefix {
            self.own.get_mut(LENGTH_LEN..).unwrap_or_default()
        } else {
            self.own.get_mut(..CONTROL).unwrap_or_default()
        };
        #[cfg(not(any(feature = "embedded-io", feature = "embedded-io-async")))]
        let dst = &mut self.own[..];
        match frame::encode_in_place(FrameHeader::new(kind, seq), used, dst) {
            Ok(len) => {
                #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
                if socket_prefix && let Some(head) = self.own.first_chunk_mut::<LENGTH_LEN>() {
                    *head = (len as u32).to_le_bytes();
                }
                self.own_len = len as u8;
                true
            }
            Err(_) => false,
        }
    }

    fn leave(&mut self, now: u32) {
        if matches!(self.state, State::Connected) {
            self.emit(Event::Disconnected);
        }
        self.state = State::Connecting;
        self.owed_pong = None;
        if !matches!(self.sending, Sending::Socket { own: false, .. }) {
            // What was waiting was for a session that is over.
            self.out_len = 0;
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            {
                self.out_prefixed = false;
            }
            if matches!(
                self.sending,
                Sending::Fresh { own: false }
                    | Sending::Stream { own: false, .. }
                    | Sending::Packet { own: false, .. }
            ) {
                // Half a frame went out. The host drops it: its end never comes whole.
                self.sending = Sending::Nothing;
            }
        }
        self.next_at = now;
        self.lead = true;
    }

    /// Resets session and framing state for a brand-new transport connection.
    pub(crate) fn reset(&mut self) {
        if matches!(self.state, State::Connected) {
            self.emit(Event::Disconnected);
        }
        self.state = State::Connecting;
        self.started = false;
        self.heard = false;
        self.turned_away = false;
        self.welcomed = false;
        self.no_session = false;
        self.own_len = 0;
        self.out_len = 0;
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        {
            self.out_prefixed = false;
        }
        self.owed_pong = None;
        self.sending = Sending::Nothing;
        self.lead = true;
    }

    /// Timers. `now_ms` is a millisecond counter that only goes forward, and may wrap.
    pub fn poll(&mut self, now_ms: u32) {
        if !self.started {
            self.started = true;
            self.next_at = now_ms;
            self.last_heard = now_ms;
        }
        if core::mem::take(&mut self.heard) {
            self.last_heard = now_ms;
        }
        if core::mem::take(&mut self.turned_away) {
            self.next_at = now_ms.wrapping_add(self.config.rejected_ms);
        }
        if core::mem::take(&mut self.welcomed) {
            // The first ping is due at once.
            self.next_at = now_ms;
        }
        if matches!(self.state, State::Rejected) && reached(now_ms, self.next_at) {
            self.state = State::Connecting;
        }
        if matches!(self.state, State::Connected) {
            // Avoid pulling in a 32-bit multiply helper (`__aeabi_lmul`) on Cortex-M0+ for a
            // small missed-heartbeat count (default 3).
            let mut quiet = 0_u32;
            for _ in 0..self.config.missed_heartbeats {
                quiet = quiet.saturating_add(self.heartbeat_ms);
            }
            // Told it has no session there, or quiet too long: gone either way. Hello starts
            // again in this same call.
            if core::mem::take(&mut self.no_session) || now_ms.wrapping_sub(self.last_heard) > quiet
            {
                self.leave(now_ms);
            } else {
                if let Some(now) = self.owed_pong
                    && self.stage_own(kind::PONG, |fields| {
                        fields.varint(now);
                    })
                {
                    self.owed_pong = None;
                }
                if reached(now_ms, self.next_at)
                    && self.stage_own(kind::PING, |fields| {
                        fields.varint(u64::from(now_ms));
                    })
                {
                    self.next_at = now_ms.wrapping_add(self.heartbeat_ms);
                }
            }
        }
        if matches!(self.state, State::Connecting) && reached(now_ms, self.next_at) {
            let name = self.config.name.as_bytes();
            let name = name.get(..NAME_MAX).unwrap_or(name);
            let roles = self.config.roles.0;
            let rx_max = self.rx_max;
            // Hello: name, roles, the longest frame taken, the interface revision.
            let staged = self.stage_own(kind::HELLO, |fields| {
                fields
                    .bytes(name)
                    .varint(u64::from(roles))
                    .varint(u64::from(rx_max))
                    .varint(u64::from(frame::INTERFACE_REVISION));
            });
            if staged {
                // The same wait every time.
                self.next_at = now_ms.wrapping_add(self.config.hello_ms);
            }
        }
    }

    /// Takes a frame that arrived. Whether it was the session's own: one that is not is
    /// for the layers above. Reads no clock.
    pub(crate) fn handle(&mut self, frame: &FrameView<'_>) -> bool {
        match (frame.kind(), self.state) {
            (kind::WELCOME, State::Connecting) => {
                // Welcome: node, session, heartbeat, the longest frame to send, revision; then what a
                // newer host adds, unread.
                let mut fields = Reader::new(frame.payload());
                let (Some(node), Some(session), Some(heartbeat_ms), Some(max_frame)) =
                    (fields.bytes(), fields.u32(), fields.u32(), fields.u32())
                else {
                    return true;
                };
                // Another wire revision: nothing it says could be read right. Turned away as
                // if the host had said so, and hello is said again later.
                if fields.varint() != Some(u64::from(frame::INTERFACE_REVISION)) {
                    self.state = State::Rejected;
                    self.turned_away = true;
                    self.emit(Event::Rejected(RejectReason::RevisionMismatch));
                    return true;
                }
                let kept = node.len().min(NODE_MAX);
                for (to, from) in self.node.iter_mut().zip(node) {
                    *to = *from;
                }
                self.node_len = kept as u8;
                self.session = session;
                // A host that names no heartbeat is not one to divide by.
                self.heartbeat_ms = if heartbeat_ms < 10 { 10 } else { heartbeat_ms };
                self.max_frame = max_frame as usize;
                self.state = State::Connected;
                self.heard = true;
                self.welcomed = true;
                self.emit(Event::Connected { session });
                true
            }
            (kind::REJECT, State::Connecting) => {
                if let Some(reason) = Reader::new(frame.payload()).u8() {
                    self.state = State::Rejected;
                    self.turned_away = true;
                    self.emit(Event::Rejected(RejectReason::from_code(reason)));
                }
                true
            }
            (kind::PING, State::Connected) => {
                self.heard = true;
                if let Some(now) = Reader::new(frame.payload()).varint() {
                    self.owed_pong = Some(now);
                }
                true
            }
            (kind::PONG, State::Connected) => {
                self.heard = true;
                true
            }
            (kind::REJECT, State::Connected) => {
                if Reader::new(frame.payload()).u8() == Some(RejectReason::NoSession.code()) {
                    self.no_session = true;
                }
                true
            }
            (kind::WELCOME | kind::REJECT | kind::HELLO, _) => true,
            (_, State::Connected) => {
                self.heard = true;
                false
            }
            // Not in a session: nothing above has anything to hear.
            _ => true,
        }
    }

    /// Takes a frame of kind `kind` whose payload `write` writes, saying how long it is
    /// or `None` if it does not fit.
    ///
    /// # Errors
    ///
    /// [`SendError`]. Nothing was taken.
    pub fn send_with(
        &mut self,
        kind: u8,
        write: impl FnOnce(&mut [u8]) -> Option<usize>,
    ) -> Result<u16, SendError> {
        if !matches!(self.state, State::Connected) {
            return Err(SendError::NotConnected);
        }
        if self.out_len != 0 {
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            {
                self.busy_drops = self.busy_drops.wrapping_add(1);
            }
            return Err(SendError::Busy);
        }
        let limit = self.max_frame();
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        let pre = self.socket_prefix && TX >= LENGTH_LEN && limit <= TX - LENGTH_LEN;
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        let offset = if pre { LENGTH_LEN } else { 0 };
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        let room = self
            .out
            .get_mut(offset..offset + limit)
            .ok_or(SendError::TooLarge)?;
        #[cfg(not(any(feature = "embedded-io", feature = "embedded-io-async")))]
        let room = self.out.get_mut(..limit).ok_or(SendError::TooLarge)?;
        let used = write(frame::payload_area(room)).ok_or(SendError::TooLarge)?;
        let seq = self.seq.wrapping_add(1);
        let len = frame::encode_in_place(FrameHeader::new(kind, seq), used, room)
            .map_err(|_| SendError::TooLarge)?;
        #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
        {
            if pre && let Some(head) = self.out.first_chunk_mut::<LENGTH_LEN>() {
                *head = (len as u32).to_le_bytes();
            }
            self.out_prefixed = pre;
        }
        self.seq = seq;
        self.out_len = len;
        Ok(seq)
    }

    /// The frame to send now and whether it is the session's own, starting one if none is
    /// going. The session's own go first.
    pub(crate) fn current(&mut self) -> Option<bool> {
        match self.sending {
            Sending::Nothing => {
                let own = if self.own_len != 0 {
                    true
                } else if self.out_len != 0 {
                    false
                } else {
                    return None;
                };
                self.sending = Sending::Fresh { own };
                Some(own)
            }
            Sending::Fresh { own }
            | Sending::Stream { own, .. }
            | Sending::Packet { own, .. }
            | Sending::Socket { own, .. } => Some(own),
        }
    }

    pub(crate) fn finished(&mut self, own: bool) {
        if own {
            self.own_len = 0;
        } else {
            self.out_len = 0;
            #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
            {
                self.out_prefixed = false;
            }
        }
        self.sending = Sending::Nothing;
    }

    /// Whether the delimiter is due now: one is owed, a frame is waiting and none is part
    /// sent.
    pub(crate) fn lead_due(&mut self) -> bool {
        self.lead
            && matches!(self.sending, Sending::Nothing | Sending::Fresh { .. })
            && self.current().is_some()
    }

    /// The delimiter owed went out.
    pub(crate) const fn led(&mut self) {
        self.lead = false;
    }

    /// Marks a leading `0x00` delimiter as owed again (for example after a partial TX write
    /// error) so the next retry terminates any partial bytes on the wire.
    #[cfg(any(feature = "embedded-io", feature = "embedded-io-async"))]
    pub(crate) const fn owe_lead(&mut self) {
        self.lead = true;
    }

    pub(crate) fn transmit(&mut self, out: &mut [u8]) -> usize {
        let mut written = 0;
        while written < out.len() {
            if self.lead_due() {
                if let Some(byte) = out.get_mut(written) {
                    *byte = 0;
                }
                written += 1;
                self.led();
                continue;
            }
            let Some(own) = self.current() else {
                break;
            };
            let bytes = if own {
                self.own_frame_bytes()
            } else {
                self.out_frame_bytes()
            };
            let Some(bytes) = bytes else {
                break;
            };
            let mut encoder = match self.sending {
                Sending::Stream { at, .. } => StreamEncoder::resume(bytes, at),
                _ => StreamEncoder::for_frame(bytes),
            };
            written += encoder.fill(out.get_mut(written..).unwrap_or_default());
            if encoder.is_done() {
                self.finished(own);
            } else {
                self.sending = Sending::Stream {
                    own,
                    at: encoder.save(),
                };
            }
        }
        written
    }

    pub(crate) fn next_segment(&mut self, mtu: SegmentMtu, out: &mut [u8]) -> Option<usize> {
        let own = self.current()?;
        let bytes = if own {
            self.own_frame_bytes()?
        } else {
            self.out_frame_bytes()?
        };
        let mut segmenter = match self.sending {
            Sending::Packet { at, .. } => Segmenter::resume(bytes, mtu, at),
            _ => Segmenter::for_frame(bytes, mtu),
        };
        let len = segmenter.next_into(out).ok().flatten();
        if segmenter.is_done() {
            self.finished(own);
        } else {
            self.sending = Sending::Packet {
                own,
                at: segmenter.save(),
            };
        }
        len
    }

    pub(crate) fn transmit_socket(&mut self, out: &mut [u8]) -> usize {
        let mut written = 0;
        while written < out.len() {
            let Some(own) = self.current() else {
                break;
            };
            let bytes = if own {
                self.own_frame_bytes()
            } else {
                self.out_frame_bytes()
            };
            let Some(bytes) = bytes else {
                break;
            };
            let mut at = match self.sending {
                Sending::Socket { at, .. } => at,
                _ => 0,
            };
            let prefix = (bytes.len() as u32).to_le_bytes();
            let total = LENGTH_LEN + bytes.len();
            while written < out.len() && at < total {
                let src = if at < LENGTH_LEN {
                    prefix.get(at..LENGTH_LEN).unwrap_or_default()
                } else {
                    bytes.get(at - LENGTH_LEN..).unwrap_or_default()
                };
                let dst = out.get_mut(written..).unwrap_or_default();
                let n = src.len().min(dst.len());
                if let (Some(d), Some(s)) = (dst.get_mut(..n), src.get(..n)) {
                    for (to, from) in d.iter_mut().zip(s) {
                        *to = *from;
                    }
                }
                written += n;
                at += n;
            }
            if at >= total {
                self.finished(own);
            } else {
                self.sending = Sending::Socket { own, at };
            }
        }
        written
    }
}
