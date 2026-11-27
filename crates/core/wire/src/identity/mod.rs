//! Zero-alloc `#![no_std]` node identity descriptor (`NodeDescriptor`) and dynamic fleet
//! directory (`FleetDirectory`).
//!
//! Devices announce a fixed 48-byte little-endian [`NodeDescriptor`] carrying a hardware serial
//! (for example a 6-byte MAC address or 12/16-byte MCU UID), chip architecture, active firmware
//! version and image hash, capability bitmask, and primary stream geometry. [`FleetDirectory`]
//! indexes peers strictly by `(family_code, serial)` so host controllers unify USB-serial and
//! network links dynamically without hardcoding board names, detect firmware version changes and
//! reboots, and evict dead nodes with zero stale entries.
//!
//! Wire layout (48 bytes, little-endian, fail-closed):
//! ```text
//! [0..2]   magic            = *b"OD"
//! [2]      version          = 1
//! [3]      chip_arch        = u8 (see `chip_arch`)
//! [4..6]   family_code      = u16 LE
//! [6]      serial_len       = u8 (0..=16; unused trailing bytes must be 0)
//! [7]      reserved         = 0
//! [8..24]  serial_bytes     = [u8; 16]
//! [24..28] firmware_version = u32 LE
//! [28..32] ofw1_hash        = u32 LE
//! [32..36] cap_bits         = u32 LE
//! [36..38] stream_w         = u16 LE
//! [38..40] stream_h         = u16 LE
//! [40..44] fourcc           = [u8; 4]
//! [44..48] reserved2        = 0 (u32 LE)
//! ```

use crate::health::HealthError;

mod directory;
mod json;

pub use directory::{FleetDirectory, FleetDirectoryConfig, FleetEntry, FleetEvent, FleetNodeState};

/// Magic bytes starting every encoded [`NodeDescriptor`]: `"OD"`.
pub const DESCRIPTOR_MAGIC: [u8; 2] = *b"OD";

/// Current node descriptor wire format version.
pub const DESCRIPTOR_VERSION: u8 = 1;

/// Fixed byte length of an encoded [`NodeDescriptor`].
pub const DESCRIPTOR_LEN: usize = 48;

/// Maximum hardware serial byte length carried in [`NodeDescriptor`].
pub const SERIAL_MAX_LEN: usize = 16;

/// Capability bit: media/image capture producer.
pub const CAP_CAMERA: u32 = 1 << 0;
/// Capability bit: on-device visual processing / detection.
pub const CAP_VISION: u32 = 1 << 1;
/// Capability bit: display / visual output surface.
pub const CAP_DISPLAY: u32 = 1 << 2;
/// Capability bit: touch / pointer input surface.
pub const CAP_TOUCH: u32 = 1 << 3;
/// Capability bit: over-the-air firmware update support.
pub const CAP_OTA: u32 = 1 << 4;
/// Capability bit: live remote `ParamTable` configuration support.
pub const CAP_PARAMS: u32 = 1 << 5;
/// Capability bit: 2-way `ClockSync` time alignment support.
pub const CAP_CLOCKSYNC: u32 = 1 << 6;
/// Capability bit: web / HTTP UI or bridge capability.
pub const CAP_WEB: u32 = 1 << 7;
/// Capability bit: batched telemetry streaming support.
pub const CAP_TELEMETRY: u32 = 1 << 8;
/// Capability bit: periodic `HealthBeacon` reporting support.
pub const CAP_HEALTH: u32 = 1 << 9;

/// Portable CPU architecture tags for [`NodeDescriptor::chip_arch`].
pub mod chip_arch {
    /// Architecture unknown or unspecified.
    pub const UNKNOWN: u8 = 0;
    /// 32-bit RISC-V IMC (no atomics, no FPU).
    pub const RV32IMC: u8 = 1;
    /// 32-bit RISC-V IMAC (atomics, no FPU).
    pub const RV32IMAC: u8 = 2;
    /// 32-bit RISC-V IMAFC (atomics + single-precision FPU).
    pub const RV32IMAFC: u8 = 3;
    /// 32-bit Xtensa LX7.
    pub const XTENSA_LX7: u8 = 4;
    /// ARM Cortex-M0 / M0+ (`thumbv6m`).
    pub const ARM_CORTEX_M0P: u8 = 5;
    /// ARM Cortex-M4F / M7 (`thumbv7em`).
    pub const ARM_CORTEX_M4F: u8 = 6;
    /// 64-bit ARM (`aarch64`).
    pub const AARCH64: u8 = 7;
    /// 64-bit x86 (`x86_64`).
    pub const X86_64: u8 = 8;
}

/// Why descriptor decoding or fleet directory registration failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DescriptorError {
    /// Bad magic, version, length, `serial_len > 16`, or non-zero reserved/padding bytes.
    Malformed,
    /// Provided serial slice exceeds [`SERIAL_MAX_LEN`].
    SerialTooLong,
    /// [`FleetDirectory`] has no free slots remaining.
    DirectoryFull,
    /// Slot index out of bounds or empty.
    InvalidSlot,
}

impl From<HealthError> for DescriptorError {
    fn from(err: HealthError) -> Self {
        match err {
            HealthError::Malformed => Self::Malformed,
            HealthError::InvalidSlot => Self::InvalidSlot,
        }
    }
}

/// Compact 48-byte node identity, firmware version, and capability descriptor.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NodeDescriptor {
    /// Caller/ecosystem hardware family code.
    pub family_code: u16,
    /// Hardware serial bytes (for example 6-byte MAC or 12/16-byte chip UID).
    pub serial_bytes: [u8; SERIAL_MAX_LEN],
    /// Number of active bytes in `serial_bytes` (`0..=16`).
    pub serial_len: u8,
    /// CPU architecture tag (see [`chip_arch`]).
    pub chip_arch: u8,
    /// Active monotonic firmware version.
    pub firmware_version: u32,
    /// Active firmware image hash / CRC-32C digest (`OFW1`).
    pub ofw1_hash: u32,
    /// Capability bitmask (`CAP_*`).
    pub cap_bits: u32,
    /// Primary media stream width (`0` if none).
    pub stream_w: u16,
    /// Primary media stream height (`0` if none).
    pub stream_h: u16,
    /// Primary media stream 4-byte FourCC (`[0; 4]` if none).
    pub fourcc: [u8; 4],
}

impl NodeDescriptor {
    /// Constructs a descriptor from `family_code`, `chip_arch`, and a hardware `serial` slice
    /// (`<= 16` bytes).
    ///
    /// # Errors
    ///
    /// [`DescriptorError::SerialTooLong`] if `serial.len() > SERIAL_MAX_LEN`.
    pub const fn from_serial(
        family_code: u16,
        chip_arch: u8,
        serial: &[u8],
    ) -> Result<Self, DescriptorError> {
        if serial.len() > SERIAL_MAX_LEN {
            return Err(DescriptorError::SerialTooLong);
        }
        let mut serial_bytes = [0_u8; SERIAL_MAX_LEN];
        let mut i = 0;
        while i < serial.len() {
            serial_bytes[i] = serial[i];
            i += 1;
        }
        Ok(Self {
            family_code,
            serial_bytes,
            serial_len: serial.len() as u8,
            chip_arch,
            firmware_version: 0,
            ofw1_hash: 0,
            cap_bits: 0,
            stream_w: 0,
            stream_h: 0,
            fourcc: [0; 4],
        })
    }

    /// Builder helper setting firmware version and `OFW1` image hash.
    #[must_use]
    pub const fn with_firmware(mut self, version: u32, ofw1_hash: u32) -> Self {
        self.firmware_version = version;
        self.ofw1_hash = ofw1_hash;
        self
    }

    /// Builder helper setting the capability bitmask (`CAP_*`).
    #[must_use]
    pub const fn with_caps(mut self, cap_bits: u32) -> Self {
        self.cap_bits = cap_bits;
        self
    }

    /// Builder helper setting primary stream dimensions and FourCC.
    #[must_use]
    pub const fn with_stream(mut self, width: u16, height: u16, fourcc: [u8; 4]) -> Self {
        self.stream_w = width;
        self.stream_h = height;
        self.fourcc = fourcc;
        self
    }

    /// Active hardware serial bytes (`&self.serial_bytes[..self.serial_len]`).
    #[must_use]
    pub fn serial(&self) -> &[u8] {
        let n = (self.serial_len as usize).min(SERIAL_MAX_LEN);
        self.serial_bytes.get(..n).unwrap_or_default()
    }

    /// Whether every capability bit in `mask` is set.
    #[must_use]
    pub const fn has_cap(&self, mask: u32) -> bool {
        (self.cap_bits & mask) == mask
    }

    /// Whether `self` and `other` represent the same physical node identity
    /// (`family_code`, `serial_len`, and `serial_bytes`).
    #[must_use]
    pub fn same_identity(&self, other: &Self) -> bool {
        self.family_code == other.family_code
            && self.serial_len == other.serial_len
            && self.serial_bytes == other.serial_bytes
    }

    /// Validates `serial_len <= 16` and zero-padded trailing serial bytes.
    ///
    /// # Errors
    ///
    /// [`DescriptorError::Malformed`] if invalid.
    pub const fn validate(&self) -> Result<(), DescriptorError> {
        let len = self.serial_len as usize;
        if len > SERIAL_MAX_LEN {
            return Err(DescriptorError::Malformed);
        }
        let mut i = len;
        while i < SERIAL_MAX_LEN {
            if self.serial_bytes[i] != 0 {
                return Err(DescriptorError::Malformed);
            }
            i += 1;
        }
        Ok(())
    }

    /// Encodes this 48-byte descriptor into `out`, returning [`DESCRIPTOR_LEN`] or `None` if too
    /// small or invalid.
    pub fn encode(&self, out: &mut [u8]) -> Option<usize> {
        if self.validate().is_err() {
            return None;
        }
        let dst = out.get_mut(..DESCRIPTOR_LEN)?;
        dst[0] = DESCRIPTOR_MAGIC[0];
        dst[1] = DESCRIPTOR_MAGIC[1];
        dst[2] = DESCRIPTOR_VERSION;
        dst[3] = self.chip_arch;
        put_u16_le(dst, 4, self.family_code)?;
        dst[6] = self.serial_len;
        dst[7] = 0;
        if let Some(s) = dst.get_mut(8..24) {
            for (to, from) in s.iter_mut().zip(self.serial_bytes) {
                *to = from;
            }
        }
        put_u32_le(dst, 24, self.firmware_version)?;
        put_u32_le(dst, 28, self.ofw1_hash)?;
        put_u32_le(dst, 32, self.cap_bits)?;
        put_u16_le(dst, 36, self.stream_w)?;
        put_u16_le(dst, 38, self.stream_h)?;
        dst[40] = self.fourcc[0];
        dst[41] = self.fourcc[1];
        dst[42] = self.fourcc[2];
        dst[43] = self.fourcc[3];
        put_u32_le(dst, 44, 0)?;
        Some(DESCRIPTOR_LEN)
    }

    /// Decodes and validates a 48-byte [`NodeDescriptor`] from `input`.
    ///
    /// # Errors
    ///
    /// [`DescriptorError::Malformed`] on wrong length, bad magic/version, non-zero reserved or
    /// padding bytes, or `serial_len > 16`.
    pub fn decode(input: &[u8]) -> Result<Self, DescriptorError> {
        if input.len() != DESCRIPTOR_LEN {
            return Err(DescriptorError::Malformed);
        }
        if input[0] != DESCRIPTOR_MAGIC[0]
            || input[1] != DESCRIPTOR_MAGIC[1]
            || input[2] != DESCRIPTOR_VERSION
            || input[7] != 0
            || get_u32_le(input, 44) != Some(0)
        {
            return Err(DescriptorError::Malformed);
        }
        let mut serial_bytes = [0_u8; SERIAL_MAX_LEN];
        if let Some(src) = input.get(8..24) {
            for (to, &from) in serial_bytes.iter_mut().zip(src) {
                *to = from;
            }
        }
        let desc = Self {
            family_code: get_u16_le(input, 4).ok_or(DescriptorError::Malformed)?,
            serial_bytes,
            serial_len: input[6],
            chip_arch: input[3],
            firmware_version: get_u32_le(input, 24).ok_or(DescriptorError::Malformed)?,
            ofw1_hash: get_u32_le(input, 28).ok_or(DescriptorError::Malformed)?,
            cap_bits: get_u32_le(input, 32).ok_or(DescriptorError::Malformed)?,
            stream_w: get_u16_le(input, 36).ok_or(DescriptorError::Malformed)?,
            stream_h: get_u16_le(input, 38).ok_or(DescriptorError::Malformed)?,
            fourcc: [input[40], input[41], input[42], input[43]],
        };
        desc.validate()?;
        Ok(desc)
    }
}

#[inline]
fn put_u16_le(dst: &mut [u8], at: usize, v: u16) -> Option<()> {
    let [b0, b1] = v.to_le_bytes();
    let s = dst.get_mut(at..at + 2)?;
    s[0] = b0;
    s[1] = b1;
    Some(())
}

#[inline]
fn put_u32_le(dst: &mut [u8], at: usize, v: u32) -> Option<()> {
    let [b0, b1, b2, b3] = v.to_le_bytes();
    let s = dst.get_mut(at..at + 4)?;
    s[0] = b0;
    s[1] = b1;
    s[2] = b2;
    s[3] = b3;
    Some(())
}

#[inline]
fn get_u16_le(src: &[u8], at: usize) -> Option<u16> {
    let s = src.get(at..at + 2)?;
    Some(u16::from_le_bytes([s[0], s[1]]))
}

#[inline]
fn get_u32_le(src: &[u8], at: usize) -> Option<u32> {
    let s = src.get(at..at + 4)?;
    Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}
