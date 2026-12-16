//! Zero-alloc `#![no_std]` 2-way clock-synchronization codec and sample math.
//!
//! Speaks Orion's native [`kind::TIME_REQUEST`](crate::kind::TIME_REQUEST) (`0x70`) and
//! [`kind::TIME_REPLY`](crate::kind::TIME_REPLY) (`0x71`) wire format so any microcontroller over
//! USB, serial, TCP, or CAN can align its local monotonic clock directly against a host comm
//! core's `TimeService` with zero heap allocation, zero floating-point, and zero 64-bit division.

/// [`SyncRequest::clock`]: host wall clock (`CLOCK_REALTIME`).
pub const CLOCK_REALTIME: u8 = 0;

/// [`SyncRequest::clock`]: host monotonic sample clock (`CLOCK_MONOTONIC`).
pub const CLOCK_MONOTONIC: u8 = 1;

/// Maximum encoded byte length of a [`SyncRequest`] payload (`u64` varint + `u8`).
pub const SYNC_REQUEST_MAX_LEN: usize = 11;

/// Maximum encoded byte length of a [`SyncReply`] payload (three `u64` varints).
pub const SYNC_REPLY_MAX_LEN: usize = 30;

/// High 64 bits of `a * b` using only 32x32->64 products (no `__multi3` libcall on RV32).
#[inline]
const fn mul_hi_u64(a: u64, b: u64) -> u64 {
    let a_lo = (a as u32) as u64;
    let a_hi = a >> 32;
    let b_lo = (b as u32) as u64;
    let b_hi = b >> 32;
    let p0 = a_lo * b_lo;
    let p1 = a_lo * b_hi;
    let p2 = a_hi * b_lo;
    let p3 = a_hi * b_hi;
    let mid = (p0 >> 32) + ((p1 as u32) as u64) + ((p2 as u32) as u64);
    p3 + (p1 >> 32) + (p2 >> 32) + (mid >> 32)
}

/// Exact `ns / 1000` for every `u64`, using zero 64-bit division and zero `u128` libcalls.
///
/// Uses `1000 = 8 * 125`: `q = ns >> 3` (`0 <= q < 2^61`), then multiplies by
/// `M = ceil(2^70 / 125) = 0x8312_6E97_8D4F_DF3C` (`125 * M = 2^70 + 76`) and shifts right by 6.
/// Because `76 * (2^61 / 125) + 124 * M < 2^70`, this is bit-exact over the full `u64` range.
#[inline]
#[must_use]
pub const fn ns_to_us_u64(ns: u64) -> u64 {
    const MAGIC_DIV_125: u64 = 0x8312_6E97_8D4F_DF3C;
    mul_hi_u64(ns >> 3, MAGIC_DIV_125) >> 6
}

/// Exact truncation-toward-zero `ns / 1000` for every `i64`, with zero 64-bit division.
#[inline]
#[must_use]
pub const fn ns_to_us_i64(ns: i64) -> i64 {
    let mag = ns_to_us_u64(ns.unsigned_abs()) as i64;
    if ns < 0 { -mag } else { mag }
}

/// Encodes a `u64` as unsigned LEB128 varint into `out`, returning bytes written or `None`.
#[inline]
fn put_varint_u64(mut v: u64, out: &mut [u8]) -> Option<usize> {
    let mut i = 0_usize;
    loop {
        let byte = (v & 0x7F) as u8;
        v >>= 7;
        let slot = out.get_mut(i)?;
        if v == 0 {
            *slot = byte;
            return Some(i + 1);
        }
        *slot = byte | 0x80;
        i += 1;
    }
}

/// Decodes an unsigned LEB128 varint `u64` from `input`, returning `(value, bytes_consumed)`.
#[inline]
fn take_varint_u64(input: &[u8]) -> Option<(u64, usize)> {
    let mut value = 0_u64;
    let mut shift = 0_u32;
    for (i, &byte) in input.iter().enumerate() {
        if shift >= 64 || (shift == 63 && byte > 1) {
            return None;
        }
        value |= u64::from(byte & 0x7F) << shift;
        if (byte & 0x80) == 0 {
            return Some((value, i + 1));
        }
        shift += 7;
    }
    None
}

/// Compact 2-way clock-sync request (`kind::TIME_REQUEST = 0x70`).
///
/// Wire-identical to `orion_msg_peers::TimeRequest`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SyncRequest {
    /// Sender's local monotonic timestamp when the request left, in nanoseconds.
    pub sent_ns: u64,
    /// Requested host clock ([`CLOCK_MONOTONIC`] or [`CLOCK_REALTIME`]).
    pub clock: u8,
}

impl SyncRequest {
    /// Builds a request for the host's monotonic sample clock (`CLOCK_MONOTONIC`).
    #[must_use]
    pub const fn monotonic(sent_ns: u64) -> Self {
        Self {
            sent_ns,
            clock: CLOCK_MONOTONIC,
        }
    }

    /// Builds a request for the host's wall clock (`CLOCK_REALTIME`).
    #[must_use]
    pub const fn realtime(sent_ns: u64) -> Self {
        Self {
            sent_ns,
            clock: CLOCK_REALTIME,
        }
    }

    /// Encodes the request into `out`, returning the encoded byte length or `None` if too small.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        let used = put_varint_u64(self.sent_ns, out)?;
        *out.get_mut(used)? = self.clock;
        Some(used + 1)
    }

    /// Decodes a request from `input` (append-only compatible: trailing bytes are ignored).
    #[must_use]
    pub fn decode(input: &[u8]) -> Option<Self> {
        let (sent_ns, used) = take_varint_u64(input)?;
        let clock = *input.get(used)?;
        Some(Self { sent_ns, clock })
    }
}

/// Compact 2-way clock-sync reply (`kind::TIME_REPLY = 0x71`).
///
/// Wire-identical to `orion_msg_peers::TimeReply`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SyncReply {
    /// Echoed `sent_ns` from the matching [`SyncRequest`].
    pub sent_ns: u64,
    /// Host timestamp when the request arrived, in nanoseconds.
    pub received_ns: u64,
    /// Host timestamp when the reply was sent, in nanoseconds.
    pub replied_ns: u64,
}

impl SyncReply {
    /// Encodes the reply into `out`, returning the encoded byte length or `None` if too small.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        let mut pos = 0_usize;
        pos += put_varint_u64(self.sent_ns, out.get_mut(pos..)?)?;
        pos += put_varint_u64(self.received_ns, out.get_mut(pos..)?)?;
        pos += put_varint_u64(self.replied_ns, out.get_mut(pos..)?)?;
        Some(pos)
    }

    /// Decodes a reply from `input` (append-only compatible: trailing bytes are ignored).
    #[must_use]
    pub fn decode(input: &[u8]) -> Option<Self> {
        let mut cur = input;
        let (sent_ns, u1) = take_varint_u64(cur)?;
        cur = cur.get(u1..)?;
        let (received_ns, u2) = take_varint_u64(cur)?;
        cur = cur.get(u2..)?;
        let (replied_ns, _) = take_varint_u64(cur)?;
        Some(Self {
            sent_ns,
            received_ns,
            replied_ns,
        })
    }

    /// Computes a 2-way offset and RTT sample given the local receive timestamp `recv_local_ns`.
    ///
    /// Returns `None` if `recv_local_ns < self.sent_ns` (local clock stepped backwards or invalid
    /// echoed timestamp). Uses only integer subtraction and `>> 1` (zero 64-bit division, zero
    /// floating-point, overflow-safe for any host/local epoch difference within `+-2^62` ns).
    #[must_use]
    pub const fn sample(&self, recv_local_ns: u64) -> Option<SyncSample> {
        let Some(round_ns) = recv_local_ns.checked_sub(self.sent_ns) else {
            return None;
        };
        let held_raw = self.replied_ns.saturating_sub(self.received_ns);
        let held_ns = if held_raw > round_ns {
            round_ns
        } else {
            held_raw
        };
        let rtt_ns = round_ns - held_ns;
        // Let d1 = t2 - t1 = offset + fwd_delay, d2 = t3 - t4 = offset - rev_delay.
        // Then d2 - d1 = (t3 - t2) - (t4 - t1) = -rtt_ns, so
        // offset = (d1 + d2) / 2 = d1 - (rtt_ns >> 1).
        let d1 = self.received_ns.wrapping_sub(self.sent_ns) as i64;
        let offset_ns = d1.wrapping_sub((rtt_ns >> 1) as i64);
        Some(SyncSample { offset_ns, rtt_ns })
    }
}

/// One raw 2-way clock-sync measurement computed from `(t1, t2, t3, t4)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SyncSample {
    /// Estimated `host_ns - local_ns` offset in nanoseconds.
    pub offset_ns: i64,
    /// Measured network/link round-trip time excluding host processing hold, in nanoseconds.
    pub rtt_ns: u64,
}

impl SyncSample {
    /// Offset converted to signed microseconds (`offset_ns / 1000`, zero 64-bit division).
    #[must_use]
    pub const fn offset_us(&self) -> i64 {
        ns_to_us_i64(self.offset_ns)
    }

    /// Round-trip time converted to microseconds, clamped to `u32::MAX` (zero 64-bit division).
    #[must_use]
    pub const fn rtt_us(&self) -> u32 {
        let us = ns_to_us_u64(self.rtt_ns);
        if us > u32::MAX as u64 {
            u32::MAX
        } else {
            us as u32
        }
    }
}
