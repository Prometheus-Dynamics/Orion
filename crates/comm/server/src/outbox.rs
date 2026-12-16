//! What waits to be sent to one session. Bounded, and reused: it stops allocating once it has
//! grown to what the session needs.

use std::collections::VecDeque;

use orion_wire::{FrameHeader, frame};

use crate::fd::OwnedFd;

/// Post-burst capacity ceiling: once an outbox drains completely, trim any multi-frame
/// backpressure spike above `SHRINK_ABOVE` back to `SHRINK_TO` so steady 64 KiB+ multi-frame
/// overlaps never thrash while bursts cannot pin MiBs of RSS.
const SHRINK_ABOVE: usize = 512 * 1024;
const SHRINK_TO: usize = 256 * 1024;

/// Frames queued for one session, oldest first.
#[derive(Debug, Default)]
pub(crate) struct Outbox {
    bytes: Vec<u8>,
    /// Where the oldest unsent frame starts in `bytes`.
    head: usize,
    /// For each queued frame: its length and how many descriptors go with it.
    frames: VecDeque<(u32, u8)>,
    fds: VecDeque<OwnedFd>,
}

impl Outbox {
    /// Bytes waiting.
    pub(crate) fn pending(&self) -> usize {
        self.bytes.len() - self.head
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    fn prepare_tail(&mut self, limit: usize) {
        if self.head > 0 && self.head == self.bytes.len() {
            self.bytes.clear();
            self.head = 0;
        } else if self.head >= limit {
            // Sent bytes are taking more room than the outbox is allowed: move the rest down.
            let rem = self.bytes.len() - self.head;
            self.bytes.copy_within(self.head.., 0);
            self.bytes.truncate(rem);
            self.head = 0;
        }
    }

    /// Ensures `self.bytes` has room for `additional` bytes, rounding growth up to a small
    /// alignment boundary (256 B for control frames, 4 KiB for streaming frames) so minor
    /// varint/payload-size fluctuations never trigger mid-stream reallocations.
    fn reserve_for(&mut self, additional: usize) {
        let needed = self.bytes.len().saturating_add(additional);
        if self.bytes.capacity() < needed {
            let mask = if needed > 4096 { 4095 } else { 255 };
            let rounded = needed.saturating_add(mask) & !mask;
            self.bytes.reserve(rounded - self.bytes.len());
        }
    }

    /// Queues `frame`, unless that would put more than `limit` bytes in the outbox.
    pub(crate) fn push(
        &mut self,
        frame: &[u8],
        fds: impl IntoIterator<Item = OwnedFd>,
        limit: usize,
    ) -> bool {
        if self.pending() + frame.len() > limit {
            return false;
        }
        self.prepare_tail(limit);
        self.reserve_for(frame.len());
        self.bytes.extend_from_slice(frame);
        let before = self.fds.len();
        self.fds.extend(fds);
        self.frames
            .push_back((frame.len() as u32, (self.fds.len() - before) as u8));
        true
    }

    /// Encodes `header` + `payload` directly at the tail of `self.bytes` without an intermediate
    /// scratch copy or zero-fill `memset`. Returns `Ok(true)` if queued, `Ok(false)` if `limit`
    /// would be exceeded, or `Err(())` if encoding failed.
    pub(crate) fn push_frame(
        &mut self,
        header: FrameHeader,
        payload: &[u8],
        fds: impl IntoIterator<Item = OwnedFd>,
        limit: usize,
    ) -> Result<bool, ()> {
        self.push_frame_with_crc(
            header,
            payload,
            frame::crc32c_frame(header, payload),
            fds,
            limit,
        )
    }

    /// Encodes `header` + `payload` using a caller-supplied CRC-32C trailer.
    pub(crate) fn push_frame_with_crc(
        &mut self,
        header: FrameHeader,
        payload: &[u8],
        crc: u32,
        fds: impl IntoIterator<Item = OwnedFd>,
        limit: usize,
    ) -> Result<bool, ()> {
        let Some(len) = payload.len().checked_add(frame::FRAME_OVERHEAD) else {
            return Err(());
        };
        if self.pending() + len > limit {
            return Ok(false);
        }
        self.prepare_tail(limit);
        self.reserve_for(len);
        self.bytes.extend_from_slice(&header.to_bytes());
        self.bytes.extend_from_slice(payload);
        self.bytes.extend_from_slice(&crc.to_le_bytes());
        let before = self.fds.len();
        self.fds.extend(fds);
        self.frames
            .push_back((len as u32, (self.fds.len() - before) as u8));
        Ok(true)
    }

    /// Encodes `header` + `prefix` + `tail` directly at the tail of `self.bytes` without an
    /// intermediate scratch copy or zero-fill `memset`. Returns `Ok(true)` if queued, `Ok(false)`
    /// if `limit` would be exceeded, or `Err(())` if encoding failed.
    pub(crate) fn push_frame_parts(
        &mut self,
        header: FrameHeader,
        prefix: &[u8],
        tail: &[u8],
        fds: impl IntoIterator<Item = OwnedFd>,
        limit: usize,
    ) -> Result<bool, ()> {
        self.push_frame_parts_with_crc(
            header,
            prefix,
            tail,
            frame::crc32c_frame_parts(header, prefix, tail),
            fds,
            limit,
        )
    }

    /// Encodes `header` + `prefix` + `tail` using a caller-supplied CRC-32C trailer.
    pub(crate) fn push_frame_parts_with_crc(
        &mut self,
        header: FrameHeader,
        prefix: &[u8],
        tail: &[u8],
        crc: u32,
        fds: impl IntoIterator<Item = OwnedFd>,
        limit: usize,
    ) -> Result<bool, ()> {
        let Some(payload_len) = prefix.len().checked_add(tail.len()) else {
            return Err(());
        };
        let Some(len) = payload_len.checked_add(frame::FRAME_OVERHEAD) else {
            return Err(());
        };
        if self.pending() + len > limit {
            return Ok(false);
        }
        self.prepare_tail(limit);
        self.reserve_for(len);
        self.bytes.extend_from_slice(&header.to_bytes());
        self.bytes.extend_from_slice(prefix);
        self.bytes.extend_from_slice(tail);
        self.bytes.extend_from_slice(&crc.to_le_bytes());
        let before = self.fds.len();
        self.fds.extend(fds);
        self.frames
            .push_back((len as u32, (self.fds.len() - before) as u8));
        Ok(true)
    }

    /// Moves the oldest frame into `frame` and its descriptors into `fds`. `false` if there is
    /// none.
    pub(crate) fn pop(&mut self, frame: &mut Vec<u8>, fds: &mut Vec<OwnedFd>) -> bool {
        let Some((len, count)) = self.frames.pop_front() else {
            return false;
        };
        let end = self.head + len as usize;
        if self.head == 0 && self.frames.is_empty() {
            // Steady-state single-frame fast path: swap buffers in O(1) without copying.
            std::mem::swap(&mut self.bytes, frame);
            self.bytes.clear();
            if self.bytes.capacity() > SHRINK_ABOVE {
                self.bytes.shrink_to(SHRINK_TO);
            }
        } else {
            frame.clear();
            frame.extend_from_slice(&self.bytes[self.head..end]);
            self.head = end;
            if self.frames.is_empty() {
                self.bytes.clear();
                self.head = 0;
                if self.bytes.capacity() > SHRINK_ABOVE {
                    self.bytes.shrink_to(SHRINK_TO);
                }
            }
        }
        fds.clear();
        if count > 0 {
            fds.extend(self.fds.drain(..usize::from(count)));
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_come_out_in_order_and_the_bound_holds() {
        let mut outbox = Outbox::default();
        assert!(outbox.push(&[1; 10], [], 32));
        assert!(outbox.push(&[2; 20], [], 32));
        assert!(!outbox.push(&[3; 3], [], 32), "33 bytes would wait");
        assert_eq!(outbox.pending(), 30);
        let (mut frame, mut fds) = (Vec::new(), Vec::new());
        assert!(outbox.pop(&mut frame, &mut fds));
        assert_eq!(frame, [1; 10]);
        assert!(outbox.push(&[3; 3], [], 32));
        assert!(outbox.pop(&mut frame, &mut fds));
        assert_eq!(frame, [2; 20]);
        assert!(outbox.pop(&mut frame, &mut fds));
        assert_eq!(frame, [3; 3]);
        assert!(!outbox.pop(&mut frame, &mut fds) && outbox.is_empty());
    }

    #[test]
    fn the_buffer_does_not_grow_without_bound_under_a_steady_flow() {
        let mut outbox = Outbox::default();
        let (mut frame, mut fds) = (Vec::new(), Vec::new());
        // Never empty, so the buffer is never simply reset.
        assert!(outbox.push(&[0; 100], [], 1000));
        for round in 0..10_000_u32 {
            assert!(outbox.push(&[round as u8; 100], [], 1000));
            assert!(outbox.pop(&mut frame, &mut fds));
        }
        assert!(
            outbox.bytes.capacity() <= 4096,
            "{}",
            outbox.bytes.capacity()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn descriptors_stay_with_their_frame() {
        let file = || OwnedFd::from(std::fs::File::open("/proc/self/exe").expect("file"));
        let mut outbox = Outbox::default();
        assert!(outbox.push(b"none", [], 100));
        assert!(outbox.push(b"two", [file(), file()], 100));
        assert!(outbox.push(b"one", [file()], 100));
        let (mut frame, mut fds) = (Vec::new(), Vec::new());
        for (bytes, count) in [(&b"none"[..], 0), (b"two", 2), (b"one", 1)] {
            assert!(outbox.pop(&mut frame, &mut fds));
            assert_eq!((frame.as_slice(), fds.len()), (bytes, count));
        }
    }

    #[test]
    fn push_frame_encodes_directly_and_trims_post_burst_capacity() {
        let mut outbox = Outbox::default();
        let payload = vec![0xAB_u8; 40_000];
        let limit = 1024 * 1024;
        for seq in 0..16_u16 {
            assert_eq!(
                outbox.push_frame(FrameHeader::new(42, seq), &payload, [], limit),
                Ok(true)
            );
        }
        assert!(outbox.bytes.capacity() > SHRINK_ABOVE);
        let (mut frame, mut fds) = (Vec::new(), Vec::new());
        for seq in 0..16_u16 {
            assert!(outbox.pop(&mut frame, &mut fds));
            let view = frame::decode(&frame).expect("valid encoded frame");
            assert_eq!(view.kind(), 42);
            assert_eq!(view.seq(), seq);
            assert_eq!(view.payload(), payload.as_slice());
        }
        assert!(outbox.is_empty());
        assert!(
            outbox.bytes.capacity() <= SHRINK_TO,
            "drained outbox must trim post-burst capacity <= {SHRINK_TO}, got {}",
            outbox.bytes.capacity()
        );
    }
}
