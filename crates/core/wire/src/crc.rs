//! CRC-32C (Castagnoli), reflected, init `0xFFFF_FFFF`, final XOR `0xFFFF_FFFF`.
//!
//! The default `no_std` implementation uses a 16-entry nibble table (64 bytes of flash). The
//! `crc-table` feature switches to the classic 256-entry byte table (1 KiB), and `crc-slice4`
//! switches to slicing-by-4 (4 KiB). Hosted `std` builds use hardware CRC-32C instructions on
//! `x86_64` (SSE4.2) and `aarch64` (ARMv8 `crc`), and automatically enable slicing-by-4 on
//! other hosted architectures (such as `armv7` and `riscv64` Linux) for 3-4x faster software CRC.

#![allow(unsafe_code)]
// Every table index below is masked to the table size, so indexing cannot go out of bounds.
#![allow(clippy::indexing_slicing)]

/// Reflected CRC-32C polynomial.
const POLY: u32 = 0x82F6_3B78;

const fn step_bits(mut crc: u32, bits: u32) -> u32 {
    let mut i = 0;
    while i < bits {
        crc = if crc & 1 != 0 {
            (crc >> 1) ^ POLY
        } else {
            crc >> 1
        };
        i += 1;
    }
    crc
}

#[cfg(all(
    not(feature = "crc-table"),
    not(feature = "crc-slice4"),
    not(all(
        feature = "std",
        not(any(target_arch = "x86_64", target_arch = "aarch64"))
    ))
))]
const NIBBLE_TABLE: [u32; 16] = {
    let mut table = [0u32; 16];
    let mut i = 0;
    while i < 16 {
        table[i] = step_bits(i as u32, 4);
        i += 1;
    }
    table
};

#[cfg(all(feature = "crc-table", not(feature = "crc-slice4")))]
const BYTE_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        table[i] = step_bits(i as u32, 8);
        i += 1;
    }
    table
};

#[cfg(any(
    feature = "crc-slice4",
    all(
        feature = "std",
        not(feature = "crc-table"),
        not(any(target_arch = "x86_64", target_arch = "aarch64"))
    )
))]
const SLICE4_TABLE: [[u32; 256]; 4] = {
    let mut tables = [[0u32; 256]; 4];
    let mut i = 0;
    while i < 256 {
        tables[0][i] = step_bits(i as u32, 8);
        i += 1;
    }
    let mut t = 1;
    while t < 4 {
        let mut i = 0;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            i += 1;
        }
        t += 1;
    }
    tables
};

#[cfg(all(
    not(feature = "crc-table"),
    not(feature = "crc-slice4"),
    not(all(
        feature = "std",
        not(any(target_arch = "x86_64", target_arch = "aarch64"))
    ))
))]
#[inline]
fn update_byte(crc: u32, byte: u8) -> u32 {
    let crc = crc ^ u32::from(byte);
    // `& 0xF` keeps the index in bounds; the compiler elides the check.
    let crc = (crc >> 4) ^ NIBBLE_TABLE[(crc & 0xF) as usize];
    (crc >> 4) ^ NIBBLE_TABLE[(crc & 0xF) as usize]
}

#[cfg(all(feature = "crc-table", not(feature = "crc-slice4")))]
#[inline]
fn update_byte(crc: u32, byte: u8) -> u32 {
    (crc >> 8) ^ BYTE_TABLE[((crc ^ u32::from(byte)) & 0xFF) as usize]
}

#[cfg(any(
    feature = "crc-slice4",
    all(
        feature = "std",
        not(feature = "crc-table"),
        not(any(target_arch = "x86_64", target_arch = "aarch64"))
    )
))]
#[inline]
fn update_byte(crc: u32, byte: u8) -> u32 {
    (crc >> 8) ^ SLICE4_TABLE[0][((crc ^ u32::from(byte)) & 0xFF) as usize]
}

/// Software CRC-32C of `bytes`, continuing from the reflected register `state`.
fn update_software(mut state: u32, bytes: &[u8]) -> u32 {
    #[cfg(any(
        feature = "crc-slice4",
        all(
            feature = "std",
            not(feature = "crc-table"),
            not(any(target_arch = "x86_64", target_arch = "aarch64"))
        )
    ))]
    {
        // Align the leading 0..3 bytes so strict-alignment 32-bit MCUs (RISC-V, Cortex-M0+)
        // issue a single 32-bit load per word instead of four byte loads and shifts.
        // SAFETY: `align_to::<u32>()` reinterprets the aligned middle subslice as `[u32]`,
        // which has no invalid bit patterns; endianness is normalized via `u32::from_le`.
        let (head, words, tail) = unsafe { bytes.align_to::<u32>() };
        for &byte in head {
            state = update_byte(state, byte);
        }
        for &raw in words {
            let w = state ^ u32::from_le(raw);
            state = SLICE4_TABLE[3][(w & 0xFF) as usize]
                ^ SLICE4_TABLE[2][((w >> 8) & 0xFF) as usize]
                ^ SLICE4_TABLE[1][((w >> 16) & 0xFF) as usize]
                ^ SLICE4_TABLE[0][(w >> 24) as usize];
        }
        for &byte in tail {
            state = update_byte(state, byte);
        }
        state
    }
    #[cfg(not(any(
        feature = "crc-slice4",
        all(
            feature = "std",
            not(feature = "crc-table"),
            not(any(target_arch = "x86_64", target_arch = "aarch64"))
        )
    )))]
    {
        for &byte in bytes {
            state = update_byte(state, byte);
        }
        state
    }
}

#[cfg(all(feature = "crc-extern", target_os = "none"))]
unsafe extern "Rust" {
    /// The firmware's CRC-32C routine (feature `crc-extern`, bare-metal targets only; on hosted
    /// targets the feature does nothing, so `--all-features` builds link): continues the reflected CRC-32C
    /// register `state` (initially `0xFFFF_FFFF`, no final XOR) over `bytes` and returns the new
    /// register. Defined by the firmware with `#[unsafe(no_mangle)]`, for example over the STM32
    /// CRC unit with polynomial `0x1EDC_6F41`, byte-reversed input and reversed output, `INIT`
    /// set to `state.reverse_bits()`.
    pub fn orion_wire_crc32c_update(state: u32, bytes: &[u8]) -> u32;
}

#[inline]
fn update_slice(state: u32, bytes: &[u8]) -> u32 {
    #[cfg(all(feature = "crc-extern", target_os = "none"))]
    {
        // SAFETY: the firmware defines the routine with this signature (feature contract).
        return unsafe { orion_wire_crc32c_update(state, bytes) };
    }
    #[cfg(all(
        not(all(feature = "crc-extern", target_os = "none")),
        target_arch = "aarch64",
        target_feature = "crc"
    ))]
    {
        // SAFETY: the target is built with the `crc` feature.
        return unsafe { hw::aarch64(state, bytes) };
    }
    #[cfg(all(
        not(all(feature = "crc-extern", target_os = "none")),
        target_arch = "x86_64",
        target_feature = "sse4.2"
    ))]
    {
        // SAFETY: the target is built with SSE4.2.
        return unsafe { hw::x86_64(state, bytes) };
    }
    #[allow(unreachable_code)]
    {
        #[cfg(all(
            feature = "std",
            not(all(feature = "crc-extern", target_os = "none")),
            target_arch = "aarch64",
            not(target_feature = "crc")
        ))]
        if std::arch::is_aarch64_feature_detected!("crc") {
            // SAFETY: the CPU reported the `crc` feature.
            return unsafe { hw::aarch64(state, bytes) };
        }
        #[cfg(all(
            feature = "std",
            not(all(feature = "crc-extern", target_os = "none")),
            target_arch = "x86_64",
            not(target_feature = "sse4.2")
        ))]
        if std::arch::is_x86_feature_detected!("sse4.2") {
            // SAFETY: the CPU reported SSE4.2.
            return unsafe { hw::x86_64(state, bytes) };
        }
        update_software(state, bytes)
    }
}

/// GF(2) CRC-32C shift-matrix helpers used at compile time by the 3-way striped hardware path
/// and (on hosted `std` builds) by O(log N) CRC-32C combining for multi-subscriber fan-out.
#[cfg(any(
    feature = "std",
    all(
        not(all(feature = "crc-extern", target_os = "none")),
        any(target_arch = "aarch64", target_arch = "x86_64")
    )
))]
#[allow(dead_code)]
mod gf2 {
    use super::{POLY, step_bits};

    /// Multiplies a 32x32 GF(2) matrix by a 32-bit CRC register vector.
    #[inline(always)]
    pub(super) const fn mul(mat: &[u32; 32], mut vec: u32) -> u32 {
        let mut sum = 0_u32;
        let mut bit = 0_usize;
        while vec != 0 {
            if vec & 1 != 0 {
                sum ^= mat[bit];
            }
            vec >>= 1;
            bit += 1;
        }
        sum
    }

    pub(super) const fn square(mat: &[u32; 32]) -> [u32; 32] {
        let mut out = [0_u32; 32];
        let mut i = 0_usize;
        while i < 32 {
            out[i] = mul(mat, mat[i]);
            i += 1;
        }
        out
    }

    /// Builds a 32x32 GF(2) operator that advances a reflected CRC-32C register by `zero_bytes`
    /// zero bytes in O(log zero_bytes) steps at compile time.
    pub(super) const fn shift_matrix(mut zero_bytes: usize) -> [u32; 32] {
        // Base operator: advance register by 1 bit (`step_bits(1 << i, 1)`).
        let mut odd = [0_u32; 32];
        odd[0] = POLY;
        let mut i = 1_usize;
        while i < 32 {
            odd[i] = 1_u32 << (i - 1);
            i += 1;
        }
        // Square 3 times -> advance by 8 bits (1 byte).
        let mut step = square(&square(&square(&odd)));
        // Identity matrix.
        let mut acc = [0_u32; 32];
        let mut j = 0_usize;
        while j < 32 {
            acc[j] = 1_u32 << j;
            j += 1;
        }
        while zero_bytes != 0 {
            if zero_bytes & 1 != 0 {
                let mut next = [0_u32; 32];
                let mut k = 0_usize;
                while k < 32 {
                    next[k] = mul(&step, acc[k]);
                    k += 1;
                }
                acc = next;
            }
            step = square(&step);
            zero_bytes >>= 1;
        }
        // Sanity anchor so `step_bits` stays used if needed.
        let _ = step_bits(0, 0);
        acc
    }

    /// Precomputed zero-byte shift matrices for powers of two `2^0 .. 2^23` bytes (up to 16 MiB
    /// in a single bit-scan without runtime matrix squaring). Hosted `std` only: 0 bytes on MCU.
    #[cfg(feature = "std")]
    const POW2_SHIFT: [[u32; 32]; 24] = {
        let mut tables = [[0_u32; 32]; 24];
        let mut cur = shift_matrix(1);
        let mut i = 0_usize;
        while i < 24 {
            tables[i] = cur;
            cur = square(&cur);
            i += 1;
        }
        tables
    };

    /// Advances a reflected CRC-32C register `state` by `zero_bytes` zero bytes in O(popcount).
    #[cfg(feature = "std")]
    #[inline]
    pub(super) fn shift_zeros(mut state: u32, mut zero_bytes: usize) -> u32 {
        const CHUNK: usize = 1 << 24;
        while zero_bytes >= CHUNK {
            state = mul(&POW2_SHIFT[23], state);
            state = mul(&POW2_SHIFT[23], state);
            zero_bytes -= CHUNK;
        }
        while zero_bytes != 0 {
            let bit = zero_bytes.trailing_zeros() as usize;
            state = mul(&POW2_SHIFT[bit], state);
            zero_bytes &= zero_bytes - 1;
        }
        state
    }
}

/// The CRC-32C instructions: 3-way interleaved 1024-byte stripes (hiding the 3-cycle latency of
/// `crc32q` / `crc32cx` on x86-64 and ARMv8 Cortex-A76), followed by 8-byte words and tail bytes.
/// Both use the reflected Castagnoli polynomial, the same register the software path keeps.
#[cfg(all(
    not(all(feature = "crc-extern", target_os = "none")),
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[allow(dead_code)]
mod hw {
    use super::gf2;

    /// Bytes per stripe in the 3-way interleaved loop (3 * 1024 = 3072 bytes per combine).
    const STRIPE: usize = 1024;
    const STRIPES_BYTES: usize = STRIPE * 3;

    const SHIFT_1X: [u32; 32] = gf2::shift_matrix(STRIPE);
    const SHIFT_2X: [u32; 32] = gf2::shift_matrix(STRIPE * 2);

    #[inline(always)]
    fn combine3(c0: u32, c1: u32, c2: u32) -> u32 {
        gf2::mul(&SHIFT_2X, c0) ^ gf2::mul(&SHIFT_1X, c1) ^ c2
    }

    #[cfg(target_arch = "aarch64")]
    #[target_feature(enable = "crc")]
    pub unsafe fn aarch64(mut state: u32, mut bytes: &[u8]) -> u32 {
        use core::arch::aarch64::{__crc32cb, __crc32cd};
        while bytes.len() >= STRIPES_BYTES {
            let (block, rest) = bytes.split_at(STRIPES_BYTES);
            let (s0, rem) = block.split_at(STRIPE);
            let (s1, s2) = rem.split_at(STRIPE);
            let (w0, _) = s0.as_chunks::<8>();
            let (w1, _) = s1.as_chunks::<8>();
            let (w2, _) = s2.as_chunks::<8>();
            let (mut c0, mut c1, mut c2) = (state, 0_u32, 0_u32);
            for i in 0..(STRIPE / 8) {
                c0 = __crc32cd(c0, u64::from_le_bytes(w0[i]));
                c1 = __crc32cd(c1, u64::from_le_bytes(w1[i]));
                c2 = __crc32cd(c2, u64::from_le_bytes(w2[i]));
            }
            state = combine3(c0, c1, c2);
            bytes = rest;
        }
        let (words, tail) = bytes.as_chunks::<8>();
        for word in words {
            state = __crc32cd(state, u64::from_le_bytes(*word));
        }
        for &byte in tail {
            state = __crc32cb(state, byte);
        }
        state
    }

    #[cfg(target_arch = "x86_64")]
    #[target_feature(enable = "sse4.2")]
    pub unsafe fn x86_64(mut state: u32, mut bytes: &[u8]) -> u32 {
        use core::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
        while bytes.len() >= STRIPES_BYTES {
            let (block, rest) = bytes.split_at(STRIPES_BYTES);
            let (s0, rem) = block.split_at(STRIPE);
            let (s1, s2) = rem.split_at(STRIPE);
            let (w0, _) = s0.as_chunks::<8>();
            let (w1, _) = s1.as_chunks::<8>();
            let (w2, _) = s2.as_chunks::<8>();
            let (mut c0, mut c1, mut c2) = (u64::from(state), 0_u64, 0_u64);
            for i in 0..(STRIPE / 8) {
                c0 = _mm_crc32_u64(c0, u64::from_le_bytes(w0[i]));
                c1 = _mm_crc32_u64(c1, u64::from_le_bytes(w1[i]));
                c2 = _mm_crc32_u64(c2, u64::from_le_bytes(w2[i]));
            }
            state = combine3(c0 as u32, c1 as u32, c2 as u32);
            bytes = rest;
        }
        let mut wide = u64::from(state);
        let (words, tail) = bytes.as_chunks::<8>();
        for word in words {
            wide = _mm_crc32_u64(wide, u64::from_le_bytes(*word));
        }
        // The 64-bit form keeps the CRC in the low 32 bits.
        let mut state = wide as u32;
        for &byte in tail {
            state = _mm_crc32_u8(state, byte);
        }
        state
    }
}

/// Incremental CRC-32C state.
///
/// ```
/// let mut crc = orion_wire::Crc32c::new();
/// crc.update(b"1234");
/// crc.update(b"56789");
/// assert_eq!(crc.finish(), 0xE306_9283);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Crc32c {
    state: u32,
}

impl Crc32c {
    /// Fresh state.
    #[must_use]
    pub const fn new() -> Self {
        Self { state: 0xFFFF_FFFF }
    }

    /// Feeds `bytes` into the checksum.
    ///
    /// Uses the CPU's CRC-32C instructions where it has them: ARMv8 `CRC32CB/CRC32CX` (built for a
    /// target with the `crc` feature, or detected at run time with `std`), x86-64 SSE4.2 `crc32`
    /// (likewise). With the `crc-extern` feature a bare-metal firmware supplies the routine
    /// instead, for example over a CRC peripheral (`orion_wire_crc32c_update`).
    pub fn update(&mut self, bytes: &[u8]) {
        self.state = update_slice(self.state, bytes);
    }

    /// Feeds a single byte into the checksum.
    pub fn update_byte(&mut self, byte: u8) {
        self.state = update_byte(self.state, byte);
    }

    /// Final checksum value. The state is not consumed, so more bytes may follow.
    #[must_use]
    pub const fn finish(&self) -> u32 {
        self.state ^ 0xFFFF_FFFF
    }
}

impl Default for Crc32c {
    fn default() -> Self {
        Self::new()
    }
}

/// One-shot CRC-32C of `bytes`.
#[must_use]
pub fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = Crc32c::new();
    crc.update(bytes);
    crc.finish()
}

/// Folds `bytes` into an un-inverted reflected CRC-32C register `state` (starting from `0` to
/// produce a linear suffix checksum that can be combined with any header in O(log len)).
#[cfg(feature = "std")]
#[inline]
pub(crate) fn update_raw(state: u32, bytes: &[u8]) -> u32 {
    update_slice(state, bytes)
}

/// Combines a frame header's un-inverted CRC register (`update_raw(0xFFFF_FFFF, header)`) with a
/// zero-initialized body checksum (`update_raw(0, body)`) of `body_len` bytes, returning the final
/// CRC-32C trailer.
#[cfg(feature = "std")]
#[inline]
pub(crate) fn combine_header_and_body(
    header_bytes: &[u8; 4],
    body_raw: u32,
    body_len: usize,
) -> u32 {
    let hdr_state = update_slice(0xFFFF_FFFF, header_bytes);
    (gf2::shift_zeros(hdr_state, body_len) ^ body_raw) ^ 0xFFFF_FFFF
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The hardware paths (when this machine has them) agree with the software one at every
    /// length and alignment, including split updates.
    #[test]
    fn every_path_matches_the_software_crc() {
        let data: [u8; 300] = core::array::from_fn(|i| (i as u8).wrapping_mul(31).wrapping_add(7));
        for start in 0..9 {
            for len in [0, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 200, 291] {
                let bytes = &data[start..start + len];
                let want = update_software(0xFFFF_FFFF, bytes);
                assert_eq!(
                    update_slice(0xFFFF_FFFF, bytes),
                    want,
                    "start {start} len {len}"
                );
                let (a, b) = bytes.split_at(len / 3);
                let mut crc = Crc32c::new();
                crc.update(a);
                crc.update(b);
                assert_eq!(crc.finish(), want ^ 0xFFFF_FFFF);
            }
        }
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);

        // Verify multi-stripe hardware paths (> 3072 bytes) match software at boundary lengths.
        let large: [u8; 10_000] = core::array::from_fn(|i| ((i * 37 + 13) ^ (i >> 3)) as u8);
        for len in [3071, 3072, 3073, 4096, 6144, 6145, 9216, 10_000] {
            let bytes = &large[..len];
            let want = update_software(0xFFFF_FFFF, bytes);
            assert_eq!(update_slice(0xFFFF_FFFF, bytes), want, "len {len}");
        }
    }

    #[cfg(feature = "std")]
    #[test]
    fn body_crc_combine_matches_direct_frame_crc() {
        use crate::frame::{
            FrameHeader, body_crc, body_crc_parts, crc32c_frame, crc32c_frame_parts,
            crc32c_frame_with_body_crc,
        };
        let payload: std::vec::Vec<u8> = (0..70_000_usize)
            .map(|i| ((i.wrapping_mul(53) + 17) ^ (i >> 4)) as u8)
            .collect();
        for len in [
            0, 1, 3, 4, 7, 8, 15, 63, 64, 1024, 3072, 4095, 4096, 65_536, 70_000,
        ] {
            let slice = &payload[..len];
            let bc = body_crc(slice);
            assert_eq!(bc.len(), len);
            let split = len.min(19);
            let (prefix, tail) = slice.split_at(split);
            let bcp = body_crc_parts(prefix, tail);
            assert_eq!(bc, bcp);
            for (kind, seq) in [(0x35_u8, 0_u16), (0x35, 1), (0x01, 0xABCD), (0xFF, 0xFFFF)] {
                let hdr = FrameHeader::new(kind, seq);
                let direct = crc32c_frame(hdr, slice);
                let parts = crc32c_frame_parts(hdr, prefix, tail);
                let combined = crc32c_frame_with_body_crc(hdr, bc);
                assert_eq!(combined, direct, "len={len} kind={kind} seq={seq}");
                assert_eq!(combined, parts, "parts len={len} kind={kind} seq={seq}");
            }
        }
    }
}
