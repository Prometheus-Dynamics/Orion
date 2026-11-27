//! Opt-in fail-closed image compatibility and anti-downgrade guards.
//!
//! When a firmware image carries a fixed 40-byte little-endian [`ImageHeader`] (either at a
//! fixed offset via [`HeaderLocation::At`] or appended at the end via [`HeaderLocation::Trailer`]),
//! [`ImagePolicy`] checks target identity, hardware revision range, declared image length, and
//! monotonic version floor **after** SHA-256 verification and **before** activating the trial
//! slot (and optionally again at boot via [`crate::boot_checked`]).
//!
//! Leaving the guard at its default [`NoGuard`] (`type Error = Infallible`) compiles to zero
//! extra flash and RAM bytes on unguarded firmware binaries.

use core::convert::Infallible;

use orion_wire::crc32c;

use crate::flash::{FlashError, SlotFlash};

/// Magic bytes starting every [`ImageHeader`]: `"OFW1"`.
pub const IMAGE_MAGIC: [u8; 4] = *b"OFW1";

/// Fixed wire/flash length of [`ImageHeader`] in bytes.
pub const HEADER_LEN: usize = 40;

/// Current [`ImageHeader`] format version.
pub const HEADER_VERSION: u16 = 1;

/// Why an opt-in [`ImageGuard`] rejected an incoming or stored image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuardRefused {
    /// Header is missing, truncated, has bad magic/format/flags, or failed its CRC-32C.
    BadHeader,
    /// Image targets a different board/family or an incompatible hardware revision.
    IncompatibleTarget,
    /// Image version violates the monotonic anti-downgrade floor.
    Downgrade,
    /// Image header `payload_len` does not match the transferred/stored image size.
    SizeMismatch,
    /// Reading the staged image header from flash failed.
    Flash,
}

impl GuardRefused {
    /// Short human-readable rejection reason sent in `FileStatus`.
    #[must_use]
    pub const fn detail(self) -> &'static str {
        match self {
            Self::BadHeader => "image header invalid",
            Self::IncompatibleTarget => "image target incompatible",
            Self::Downgrade => "image version downgrade refused",
            Self::SizeMismatch => "image length mismatch",
            Self::Flash => "the flash failed",
        }
    }
}

impl From<FlashError> for GuardRefused {
    fn from(_: FlashError) -> Self {
        Self::Flash
    }
}

/// 16-byte fixed target / board-family identifier (zero-padded UTF-8 or opaque bytes).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TargetId(pub [u8; 16]);

impl TargetId {
    /// All-zero unset target (rejected fail-closed under [`TargetCheck::Exact`]).
    pub const EMPTY: Self = Self([0; 16]);

    /// Builds a zero-padded target ID from `name` (`1..=16` bytes, no NUL bytes).
    #[must_use]
    pub const fn from_name(name: &str) -> Option<Self> {
        let bytes = name.as_bytes();
        if bytes.is_empty() || bytes.len() > 16 {
            return None;
        }
        let mut out = [0_u8; 16];
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == 0 {
                return None;
            }
            out[i] = bytes[i];
            i += 1;
        }
        Some(Self(out))
    }

    /// Raw 16-byte target identifier.
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    /// Whether all 16 bytes are zero.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        let mut i = 0;
        while i < 16 {
            if self.0[i] != 0 {
                return false;
            }
            i += 1;
        }
        true
    }
}

/// Where [`ImageHeader`] sits inside the stored firmware image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderLocation {
    /// Fixed byte offset from the start of the image (for example `0` for prepended headers).
    At(u32),
    /// Appended as the last [`HEADER_LEN`] bytes of the image (leaves offset `0` untouched for
    /// hardware vector tables).
    Trailer,
}

impl HeaderLocation {
    /// Computes the header's byte offset in an image of `image_len` bytes, or `None` if the
    /// image is too short to hold the header at this location.
    #[must_use]
    pub const fn offset(self, image_len: u32) -> Option<u32> {
        let hlen = HEADER_LEN as u32;
        match self {
            Self::At(off) => match off.checked_add(hlen) {
                Some(end) if end <= image_len => Some(off),
                _ => None,
            },
            Self::Trailer => image_len.checked_sub(hlen),
        }
    }
}

/// Fixed 40-byte little-endian firmware image header with CRC-32C integrity check.
///
/// Layout:
/// ```text
/// [0..4]   magic          ("OFW1")
/// [4..6]   header_version (u16 LE = 1)
/// [6..8]   flags          (u16 LE = 0)
/// [8..12]  version        (u32 LE, monotonic version)
/// [12..14] hw_rev_min     (u16 LE, inclusive minimum hardware revision)
/// [14..16] hw_rev_max     (u16 LE, inclusive maximum hardware revision)
/// [16..32] target         ([u8; 16], target / board family identifier)
/// [32..36] payload_len    (u32 LE, total image byte length including this header)
/// [36..40] header_crc     (u32 LE, CRC-32C of bytes [0..36])
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImageHeader {
    /// Monotonic firmware version number.
    pub version: u32,
    /// Target / board family identifier.
    pub target: TargetId,
    /// Inclusive minimum compatible hardware revision.
    pub hw_rev_min: u16,
    /// Inclusive maximum compatible hardware revision.
    pub hw_rev_max: u16,
    /// Total image length in bytes (checked against the stored transfer length).
    pub payload_len: u32,
}

impl ImageHeader {
    /// Constructs a header for `target` and monotonic `version` covering `payload_len` total
    /// image bytes, compatible with hardware revisions `hw_rev_min..=hw_rev_max`.
    #[must_use]
    pub const fn new(
        target: TargetId,
        hw_rev_min: u16,
        hw_rev_max: u16,
        version: u32,
        payload_len: u32,
    ) -> Self {
        Self {
            version,
            target,
            hw_rev_min,
            hw_rev_max,
            payload_len,
        }
    }

    /// Encodes the header into 40 little-endian bytes with trailing CRC-32C.
    #[must_use]
    pub fn encode(&self) -> [u8; HEADER_LEN] {
        let mut out = [0_u8; HEADER_LEN];
        let mut at = 0_usize;
        let mut put = |src: &[u8]| {
            for &b in src {
                if let Some(dst) = out.get_mut(at) {
                    *dst = b;
                }
                at += 1;
            }
        };
        put(&IMAGE_MAGIC);
        put(&HEADER_VERSION.to_le_bytes());
        put(&0_u16.to_le_bytes());
        put(&self.version.to_le_bytes());
        put(&self.hw_rev_min.to_le_bytes());
        put(&self.hw_rev_max.to_le_bytes());
        put(self.target.as_bytes());
        put(&self.payload_len.to_le_bytes());
        let (body, tail) = out.split_at_mut(HEADER_LEN - 4);
        let crc = crc32c(body).to_le_bytes();
        for (to, from) in tail.iter_mut().zip(crc) {
            *to = from;
        }
        out
    }

    /// Decodes and CRC-checks a header from the start of `bytes`. Fails closed (`None`) on any
    /// truncation, magic mismatch, unknown header version, non-zero flags, invalid revision
    /// range (`hw_rev_min > hw_rev_max`), or bad CRC.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let raw = bytes.get(..HEADER_LEN)?;
        let (body, tail) = raw.split_at(HEADER_LEN - 4);
        if crc32c(body).to_le_bytes() != *tail {
            return None;
        }
        if body.get(0..4)? != IMAGE_MAGIC {
            return None;
        }
        if u16_at(body, 4)? != HEADER_VERSION || u16_at(body, 6)? != 0 {
            return None;
        }
        let version = u32_at(body, 8)?;
        let hw_rev_min = u16_at(body, 12)?;
        let hw_rev_max = u16_at(body, 14)?;
        if hw_rev_min > hw_rev_max {
            return None;
        }
        let mut target = [0_u8; 16];
        for (to, from) in target.iter_mut().zip(body.get(16..32)?) {
            *to = *from;
        }
        let payload_len = u32_at(body, 32)?;
        Some(Self {
            version,
            target: TargetId(target),
            hw_rev_min,
            hw_rev_max,
            payload_len,
        })
    }

    /// Reads and decodes the [`ImageHeader`] from `slot` of `flash` at `location`.
    ///
    /// # Errors
    ///
    /// [`GuardRefused::BadHeader`] or [`GuardRefused::Flash`].
    pub fn read_from_slot<F: SlotFlash + ?Sized>(
        flash: &F,
        slot: u8,
        image_len: u32,
        location: HeaderLocation,
    ) -> Result<Self, GuardRefused> {
        let off = location.offset(image_len).ok_or(GuardRefused::BadHeader)?;
        let mut raw = [0_u8; HEADER_LEN];
        flash.read_slot(slot, off, &mut raw)?;
        Self::decode(&raw).ok_or(GuardRefused::BadHeader)
    }
}

fn u16_at(bytes: &[u8], at: usize) -> Option<u16> {
    let b0 = *bytes.get(at)?;
    let b1 = *bytes.get(at + 1)?;
    Some(u16::from_le_bytes([b0, b1]))
}

fn u32_at(bytes: &[u8], at: usize) -> Option<u32> {
    let b0 = *bytes.get(at)?;
    let b1 = *bytes.get(at + 1)?;
    let b2 = *bytes.get(at + 2)?;
    let b3 = *bytes.get(at + 3)?;
    Some(u32::from_le_bytes([b0, b1, b2, b3]))
}

/// Fail-closed policy validating an incoming or stored firmware image before activation.
pub trait ImageGuard {
    /// Rejection error type. Default [`NoGuard`] uses [`Infallible`] so unguarded builds
    /// eliminate all guard branches in MIR with 0 B flash/RAM overhead.
    type Error: Into<GuardRefused>;

    /// `false` for [`NoGuard`] so unguarded builds compile directly to the core `Slots::commit`
    /// path with zero flash delta.
    const ENABLED: bool = true;

    /// Fast pre-check at `FILE_BEGIN` before erasing the inactive slot.
    ///
    /// # Errors
    ///
    /// `Self::Error` to reject the transfer immediately without touching flash.
    fn check_begin(&self, _size: u64) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Validates the fully received image stored in `slot` of `flash` (length `size` bytes)
    /// **after** SHA-256 verification and **before** updating the boot record.
    ///
    /// # Errors
    ///
    /// `Self::Error` to abort activation fail-closed while leaving the active slot intact.
    fn check_slot<F: SlotFlash + ?Sized>(
        &self,
        flash: &F,
        slot: u8,
        size: u32,
    ) -> Result<(), Self::Error>;
}

/// Default zero-sized no-op guard (`type Error = Infallible`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NoGuard;

impl From<Infallible> for GuardRefused {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

impl ImageGuard for NoGuard {
    type Error = Infallible;
    const ENABLED: bool = false;

    #[inline(always)]
    fn check_begin(&self, _size: u64) -> Result<(), Infallible> {
        Ok(())
    }

    #[inline(always)]
    fn check_slot<F: SlotFlash + ?Sized>(
        &self,
        _flash: &F,
        _slot: u8,
        _size: u32,
    ) -> Result<(), Infallible> {
        Ok(())
    }
}

/// Monotonic version anti-downgrade rule for [`ImagePolicy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VersionCheck {
    /// Accept any version number.
    Any,
    /// Require `candidate.version >= min` (allows same-version reflash).
    AtLeast(u32),
    /// Require strictly `candidate.version > current` (rejects all when `current == u32::MAX`).
    GreaterThan(u32),
}

/// Target and hardware-revision compatibility rule for [`ImagePolicy`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetCheck {
    /// Accept any target identifier.
    Any,
    /// Require non-empty exact [`TargetId`] match and `hw_rev_min <= board_rev <= hw_rev_max`.
    Exact {
        /// Expected target identifier (must not be [`TargetId::EMPTY`]).
        target: TargetId,
        /// This board's hardware revision.
        board_rev: u16,
    },
}

/// Built-in fail-closed compatibility and monotonic anti-downgrade policy over [`ImageHeader`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImagePolicy {
    /// Where [`ImageHeader`] sits inside the image.
    pub location: HeaderLocation,
    /// Target / board-revision compatibility check.
    pub target: TargetCheck,
    /// Monotonic version check.
    pub version: VersionCheck,
}

impl ImagePolicy {
    /// Policy requiring exact `target` + `board_rev` compatibility and `version` anti-downgrade
    /// rule, reading [`ImageHeader`] at `location`.
    #[must_use]
    pub const fn new(
        location: HeaderLocation,
        target: TargetId,
        board_rev: u16,
        version: VersionCheck,
    ) -> Self {
        Self {
            location,
            target: TargetCheck::Exact { target, board_rev },
            version,
        }
    }

    /// Monotonically raises the version floor (never lowers it).
    pub fn raise_floor(&mut self, version: u32) {
        match &mut self.version {
            VersionCheck::AtLeast(floor) | VersionCheck::GreaterThan(floor) => {
                if version > *floor {
                    *floor = version;
                }
            }
            VersionCheck::Any => {}
        }
    }

    /// Validates a decoded [`ImageHeader`] against this policy and `total_size`.
    ///
    /// # Errors
    ///
    /// [`GuardRefused`].
    pub const fn validate_header(
        &self,
        header: &ImageHeader,
        total_size: u32,
    ) -> Result<(), GuardRefused> {
        if let TargetCheck::Exact { target, board_rev } = self.target {
            if target.is_empty() || header.target.is_empty() {
                return Err(GuardRefused::IncompatibleTarget);
            }
            let a = target.as_bytes();
            let b = header.target.as_bytes();
            let mut i = 0;
            while i < 16 {
                if a[i] != b[i] {
                    return Err(GuardRefused::IncompatibleTarget);
                }
                i += 1;
            }
            if board_rev < header.hw_rev_min || board_rev > header.hw_rev_max {
                return Err(GuardRefused::IncompatibleTarget);
            }
        }
        if header.payload_len != total_size {
            return Err(GuardRefused::SizeMismatch);
        }
        let ok_ver = match self.version {
            VersionCheck::Any => true,
            VersionCheck::AtLeast(min) => header.version >= min,
            VersionCheck::GreaterThan(cur) => header.version > cur,
        };
        if !ok_ver {
            return Err(GuardRefused::Downgrade);
        }
        Ok(())
    }

    /// Reads and validates the [`ImageHeader`] stored in `slot` of `flash`.
    ///
    /// # Errors
    ///
    /// [`GuardRefused`].
    pub fn validate_slot<F: SlotFlash + ?Sized>(
        &self,
        flash: &F,
        slot: u8,
        total_size: u32,
    ) -> Result<ImageHeader, GuardRefused> {
        let header = ImageHeader::read_from_slot(flash, slot, total_size, self.location)?;
        self.validate_header(&header, total_size)?;
        Ok(header)
    }
}

impl ImageGuard for ImagePolicy {
    type Error = GuardRefused;

    fn check_begin(&self, size: u64) -> Result<(), GuardRefused> {
        let Ok(size_u32) = u32::try_from(size) else {
            return Err(GuardRefused::BadHeader);
        };
        if self.location.offset(size_u32).is_none() {
            return Err(GuardRefused::BadHeader);
        }
        Ok(())
    }

    fn check_slot<F: SlotFlash + ?Sized>(
        &self,
        flash: &F,
        slot: u8,
        size: u32,
    ) -> Result<(), GuardRefused> {
        let _ = self.validate_slot(flash, slot, size)?;
        Ok(())
    }
}
