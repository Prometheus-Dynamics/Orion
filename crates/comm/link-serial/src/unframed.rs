//! What came over a link that was not a frame, since the last frame that was: a device's own
//! words when it can no longer speak the wire, such as what its firmware prints as it panics.
//!
//! Kept only for a link someone watches ([`crate::StreamCarrier::watching`]), in a ring of fixed
//! size: the newest bytes win. Nothing is allocated once it is made.

/// What happens to a link's sessions, told to whoever watches it
/// ([`crate::StreamCarrier::watching`]).
#[derive(Debug)]
pub enum LinkEvent<'a> {
    /// A session began: the other end said something whole, a hello as a rule.
    Began,
    /// The session ended.
    Ended {
        /// What came over the link since its last whole frame that was not a frame, the newest
        /// bytes up to the watch's capacity: a device's own words when it can no longer speak
        /// the wire, such as what its firmware prints as it panics. Untrusted: see
        /// [`readable`].
        unframed: &'a [u8],
    },
}

/// A watch on a link's sessions: whom to tell, and the ring it keeps for them.
pub(crate) struct Watch {
    unframed: Unframed,
    tell: Box<dyn FnMut(LinkEvent<'_>)>,
}

impl Watch {
    pub(crate) fn new(capacity: usize, tell: impl FnMut(LinkEvent<'_>) + 'static) -> Self {
        Self {
            unframed: Unframed::new(capacity),
            tell: Box::new(tell),
        }
    }

    /// The decoder took `bytes`, and they ended a whole frame or not.
    pub(crate) fn took(&mut self, bytes: &[u8], framed: bool) {
        // Steady-state fast path: after a valid frame (`stale`), a single-chunk valid COBS frame
        // with no leading `0x00` delimiter would clear the ring, copy its bytes, and immediately
        // truncate all of them away. Skip the copy and scan completely.
        if framed && self.unframed.stale && bytes.first() != Some(&0) {
            self.unframed.clear();
            self.unframed.stale = true;
            return;
        }
        self.unframed.push(bytes);
        if framed {
            self.unframed.framed();
        }
    }

    /// The frame just taken begins the next session: what came before it was the last one's.
    pub(crate) fn keep(&mut self) {
        self.unframed.keep();
    }

    pub(crate) fn began(&mut self) {
        (self.tell)(LinkEvent::Began);
    }

    /// A session ended: says so, with what came that was not a frame.
    pub(crate) fn ended(&mut self) {
        (self.tell)(LinkEvent::Ended {
            unframed: self.unframed.take(),
        });
    }
}

/// The ring. See the module's notes.
struct Unframed {
    buf: Box<[u8]>,
    /// Index of the oldest byte held in `buf`.
    head: usize,
    /// Number of bytes currently held (`<= buf.len()`).
    len: usize,
    /// Bytes pushed since the last delimiter.
    in_packet: usize,
    /// The bytes of the last whole packet, its delimiter with them.
    last_packet: usize,
    /// A whole frame came after what is held: it is cleared before the next byte.
    stale: bool,
}

impl Unframed {
    fn new(capacity: usize) -> Self {
        Self {
            buf: vec![0; capacity].into_boxed_slice(),
            head: 0,
            len: 0,
            in_packet: 0,
            last_packet: 0,
            stale: false,
        }
    }

    /// Notes bytes the decoder took.
    fn push(&mut self, from: &[u8]) {
        let cap = self.buf.len();
        if cap == 0 || from.is_empty() {
            return;
        }
        if self.stale {
            self.clear();
        }
        if let Some(last_zero) = from.iter().rposition(|&b| b == 0) {
            self.last_packet = match from[..last_zero].iter().rposition(|&b| b == 0) {
                Some(prev_zero) => last_zero - prev_zero,
                None => self.in_packet + last_zero + 1,
            };
            self.in_packet = from.len() - 1 - last_zero;
        } else {
            self.in_packet += from.len();
        }
        if from.len() >= cap {
            self.buf.copy_from_slice(&from[from.len() - cap..]);
            self.head = 0;
            self.len = cap;
        } else {
            let drop_count = (self.len + from.len()).saturating_sub(cap);
            self.head = (self.head + drop_count) % cap;
            self.len -= drop_count;
            let tail = (self.head + self.len) % cap;
            let first = (cap - tail).min(from.len());
            self.buf[tail..tail + first].copy_from_slice(&from[..first]);
            let second = from.len() - first;
            if second > 0 {
                self.buf[..second].copy_from_slice(&from[first..]);
            }
            self.len += from.len();
        }
    }

    /// The last packet pushed was a whole frame: its bytes are not kept, and what came before
    /// it is over unless [`Unframed::keep`] says otherwise.
    fn framed(&mut self) {
        let frame = self.last_packet.min(self.len);
        self.len -= frame;
        self.last_packet = 0;
        self.stale = true;
    }

    /// The frame just noted begins a new session: what came before it belongs to the session
    /// that it ends, and is kept for that session's end.
    fn keep(&mut self) {
        self.stale = false;
    }

    /// What is held, oldest first, and empties the ring.
    fn take(&mut self) -> &[u8] {
        if self.stale {
            self.clear();
        }
        self.stale = true;
        if self.len == 0 {
            return &[];
        }
        if self.head + self.len > self.buf.len() {
            self.buf.rotate_left(self.head);
            self.head = 0;
        }
        &self.buf[self.head..self.head + self.len]
    }

    fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
        self.in_packet = 0;
        self.last_packet = 0;
        self.stale = false;
    }
}

/// Untrusted bytes as text a person can read: lossy UTF-8, with control characters other than
/// line breaks and tabs left out, and at most `limit` bytes of it, the newest.
#[must_use]
pub fn readable(bytes: &[u8], limit: usize) -> String {
    let mut text: String = String::from_utf8_lossy(bytes)
        .chars()
        .filter(|c| !c.is_control() || matches!(c, '\n' | '\t'))
        .collect();
    if text.len() > limit {
        let mut from = text.len() - limit;
        while !text.is_char_boundary(from) {
            from += 1;
        }
        text.drain(..from);
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_frame_s_bytes_are_left_out_and_what_came_before_it_ends() {
        let mut ring = Unframed::new(64);
        ring.push(b"boot\0");
        ring.push(b"\x05abcd\0");
        ring.framed();
        assert_eq!(ring.take(), b"");
        ring.push(b"panicked");
        assert_eq!(ring.take(), b"panicked");
        assert_eq!(ring.take(), b"");
    }

    #[test]
    fn what_came_before_a_new_session_s_hello_is_kept_for_the_old_one() {
        let mut ring = Unframed::new(64);
        ring.push(b"panicked at x\r\n");
        ring.push(b"\0\x03hi\0");
        ring.framed();
        ring.keep();
        assert_eq!(ring.take(), b"panicked at x\r\n\0");
    }

    #[test]
    fn the_newest_bytes_win() {
        let mut ring = Unframed::new(4);
        ring.push(b"abcdef");
        assert_eq!(ring.take(), b"cdef");
    }

    #[test]
    fn wraparound_and_fast_path_preserve_exact_semantics() {
        // Wrap around the ring buffer and truncate a trailing frame that crosses the boundary.
        let mut ring = Unframed::new(8);
        ring.push(b"12345");
        ring.push(b"abc\0\x03xy\0");
        ring.framed();
        ring.keep();
        assert_eq!(ring.take(), b"abc\0");

        // Steady-state Watch fast path: stale + framed + no leading zero stays empty even if kept.
        let mut watch = Watch::new(16, |_| {});
        watch.took(b"\x03hi\0", true);
        watch.took(b"\x05abcd\0", true);
        watch.keep();
        assert_eq!(watch.unframed.take(), b"");

        // Leading zero after stale is still preserved if the new frame starts a new session.
        watch.took(b"\x03hi\0", true);
        watch.took(b"\0\x03ok\0", true);
        watch.keep();
        assert_eq!(watch.unframed.take(), b"\0");
    }

    #[test]
    fn text_is_lossy_without_controls_and_bounded_from_the_end() {
        assert_eq!(readable(b"a\0b\x1b[0m\xffc\r\nd", 64), "ab[0m\u{fffd}c\nd");
        assert_eq!(readable("xé".as_bytes(), 2), "é");
        assert_eq!(readable("xyé".as_bytes(), 3), "yé");
        assert_eq!(readable("é".as_bytes(), 1), "");
    }
}
