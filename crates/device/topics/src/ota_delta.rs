//! Zero-alloc `#![no_std]` streaming block-diff OTA patch receiver and verifier.
//!
//! [`OtaDeltaReceiver`] reconstructs a new firmware image into the inactive flash slot of
//! [`Slots`] by copying unchanged 4 KiB blocks directly from the active slot in 256-byte stack
//! chunks (no 4 KiB RAM buffer required) and writing changed blocks verified with Castagnoli
//! CRC-32C. On [`DeltaCommit`], [`Slots::commit_checked`] reads back the entire reconstructed
//! image, verifies its whole-image SHA-256 digest and runs the opt-in [`ImageGuard`] (for example
//! [`ImagePolicy`] anti-downgrade and target checks) before marking the slot bootable on trial.
//!
//! Any malformed frame, CRC-32C mismatch, out-of-order block, base digest mismatch, SHA-256
//! mismatch, or guard refusal fails closed: staging is aborted and the active slot and dual-copy
//! boot record remain untouched.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_device_firmware::{
    CommitError, FlashError, GuardRefused, ImageGuard, NoGuard, Refused, SlotFlash, Slots,
};
use orion_msg_topics::SampleFlags;
use orion_wire::Crc32c;
use orion_wire::ota_delta::{
    CopyBlock, DELTA_ACK_LEN, DeltaAck, DeltaBegin, DeltaCommit, DeltaError, DeltaFrame,
    DeltaStatus, WriteBlock, WriteChunk, block_size_shift,
};

use crate::{PublishError, TopicState, Topics};

/// Stack buffer size used to stream `CopyBlock` bytes from the active flash slot to the inactive
/// slot without requiring a 4 KiB RAM buffer.
const COPY_CHUNK_BYTES: usize = 256;

/// Rejection codes reported in [`DeltaAck::detail`] when [`DeltaStatus::Rejected`].
pub mod delta_reject {
    /// Wire decode error (bad magic/version/length or Castagnoli CRC-32C failure).
    pub const WIRE_OR_CRC: u32 = 1;
    /// Active slot SHA-256 did not match `DeltaBegin::base_sha256`.
    pub const BASE_MISMATCH: u32 = 2;
    /// No transfer in progress or `transfer_id` mismatch.
    pub const UNKNOWN_TRANSFER: u32 = 3;
    /// Out-of-order `dst_block`, invalid `src_block`, or mismatched length.
    pub const BAD_BLOCK_ORDER: u32 = 4;
    /// Flash read/erase/write or slot staging error.
    pub const SLOT_OR_FLASH: u32 = 5;
    /// Whole-image SHA-256 digest mismatch on commit.
    pub const BAD_IMAGE_DIGEST: u32 = 6;
    /// Opt-in [`ImageGuard`] rejected the reconstructed image (target/version/header).
    pub const GUARD_REFUSED: u32 = 7;
}

/// Successful state transition reported by [`OtaDeltaReceiver::apply_frame`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaRxEvent {
    /// Target slot erased and ready to receive block operations.
    Started {
        /// Active transfer identifier.
        transfer_id: u32,
        /// Target image length in bytes.
        target_size: u32,
    },
    /// One `CopyBlock`, `WriteBlock`, or `WriteChunk` applied cleanly.
    Progress {
        /// Active transfer identifier.
        transfer_id: u32,
        /// Next expected `dst_block` index.
        next_block: u32,
        /// Cumulative bytes written into the target slot.
        bytes_written: u32,
    },
    /// Whole-image SHA-256 and [`ImageGuard`] passed; target slot is now bootable on trial.
    Committed {
        /// Completed transfer identifier.
        transfer_id: u32,
        /// Newly activated trial slot index (`0` or `1`).
        slot: u8,
        /// Verified image length in bytes.
        bytes_written: u32,
    },
}

/// Why [`OtaDeltaReceiver::apply_frame`] rejected an incoming patch frame (fail-closed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeltaRxError<E = GuardRefused> {
    /// Wire format or per-block Castagnoli CRC-32C failure.
    Wire(DeltaError),
    /// Active slot digest did not match `DeltaBegin::base_sha256`.
    BaseDigestMismatch,
    /// No active delta session or `transfer_id` did not match.
    UnknownTransfer,
    /// Out-of-order block/chunk, out-of-range `src_block`, or unexpected op count/size.
    BadBlockOrder,
    /// Underlying flash read/write failure.
    Flash(FlashError),
    /// Slot staging refused (trial pending, too large, bad digest, etc.).
    Slot(Refused),
    /// Opt-in [`ImageGuard`] rejected the reconstructed image.
    Guard(E),
}

impl<E> DeltaRxError<E> {
    /// Maps this error to a stable numeric code for [`DeltaAck::detail`].
    #[must_use]
    pub const fn code(&self) -> u32 {
        match self {
            Self::Wire(_) => delta_reject::WIRE_OR_CRC,
            Self::BaseDigestMismatch => delta_reject::BASE_MISMATCH,
            Self::UnknownTransfer => delta_reject::UNKNOWN_TRANSFER,
            Self::BadBlockOrder => delta_reject::BAD_BLOCK_ORDER,
            Self::Flash(_) => delta_reject::SLOT_OR_FLASH,
            Self::Slot(Refused::BadDigest) => delta_reject::BAD_IMAGE_DIGEST,
            Self::Slot(_) => delta_reject::SLOT_OR_FLASH,
            Self::Guard(_) => delta_reject::GUARD_REFUSED,
        }
    }
}

/// Cumulative counters maintained by [`OtaDeltaReceiver`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DeltaRxStats {
    /// Total `CopyBlock` operations applied from the active slot.
    pub blocks_copied: u32,
    /// Total changed blocks written via `WriteBlock` or completed `WriteChunk` sequences.
    pub blocks_written: u32,
    /// Total bytes reconstructed locally from the active slot (saved off the wire).
    pub bytes_copied: u32,
    /// Total changed payload bytes received over the wire.
    pub bytes_written_wire: u32,
    /// Total transfers that passed SHA-256 + `ImageGuard` and committed to trial.
    pub commits_ok: u32,
    /// Total frames or transfers rejected fail-closed.
    pub rejected: u32,
}

impl DeltaRxStats {
    /// Zeroed counters.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            blocks_copied: 0,
            blocks_written: 0,
            bytes_copied: 0,
            bytes_written_wire: 0,
            commits_ok: 0,
            rejected: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ActiveDelta {
    transfer_id: u32,
    active_slot: u8,
    block_size: u32,
    block_shift: u32,
    base_size: u32,
    target_size: u32,
    total_ops: u32,
    ops_applied: u32,
    next_block: u32,
    bytes_written: u32,
    chunk_off: u16,
    chunk_crc: Crc32c,
}

impl ActiveDelta {
    fn expected_block_len(&self, dst_block: u32) -> Option<(u32, u32)> {
        let dst_off = dst_block.checked_shl(self.block_shift)?;
        if dst_off >= self.target_size {
            return None;
        }
        let rem = self.target_size - dst_off;
        let len = if rem < self.block_size {
            rem
        } else {
            self.block_size
        };
        Some((dst_off, len))
    }
}

/// Streaming `#![no_std]` block-diff OTA patch receiver backed by [`Slots`] and [`ImageGuard`].
#[derive(Debug)]
pub struct OtaDeltaReceiver<F, G = NoGuard> {
    slots: Slots<F>,
    guard: G,
    active: Option<ActiveDelta>,
    pending_ack: Option<DeltaAck>,
    stats: DeltaRxStats,
}

impl<F: SlotFlash> OtaDeltaReceiver<F, NoGuard> {
    /// Creates an unguarded delta receiver over `slots`.
    #[must_use]
    pub fn new(slots: Slots<F>) -> Self {
        Self::with_guard(slots, NoGuard)
    }
}

impl<F: SlotFlash, G: ImageGuard> OtaDeltaReceiver<F, G> {
    /// Creates a guarded delta receiver running `guard` after whole-image SHA-256 verification
    /// and before marking the target slot bootable on trial.
    #[must_use]
    pub fn with_guard(slots: Slots<F>, guard: G) -> Self {
        Self {
            slots,
            guard,
            active: None,
            pending_ack: None,
            stats: DeltaRxStats::new(),
        }
    }

    /// Underlying [`Slots`].
    #[must_use]
    pub const fn slots(&self) -> &Slots<F> {
        &self.slots
    }

    /// Mutable access to underlying [`Slots`] (for example to call `confirm()` after boot).
    pub fn slots_mut(&mut self) -> &mut Slots<F> {
        &mut self.slots
    }

    /// Configured [`ImageGuard`].
    #[must_use]
    pub const fn guard(&self) -> &G {
        &self.guard
    }

    /// Cumulative receiver statistics.
    #[must_use]
    pub const fn stats(&self) -> DeltaRxStats {
        self.stats
    }

    /// Whether a delta transfer is currently staging into the inactive slot.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.active.is_some()
    }

    /// Latest queued [`DeltaAck`] waiting to be transmitted, if any.
    #[must_use]
    pub const fn pending_ack(&self) -> Option<DeltaAck> {
        self.pending_ack
    }

    /// Decodes and applies one wire delta frame fail-closed, queuing the corresponding
    /// [`DeltaAck`] for transmission via [`Self::poll_ack`].
    ///
    /// # Errors
    ///
    /// [`DeltaRxError`]. Any error aborts in-progress staging while leaving the active slot and
    /// dual-copy boot record completely untouched.
    pub fn apply_frame(
        &mut self,
        frame_bytes: &[u8],
    ) -> Result<DeltaRxEvent, DeltaRxError<G::Error>> {
        let frame = match DeltaFrame::decode(frame_bytes) {
            Ok(f) => f,
            Err(err) => {
                let tid = self.active.map_or(0, |a| a.transfer_id);
                return Err(self.abort(tid, DeltaRxError::Wire(err)));
            }
        };
        let res = match frame {
            DeltaFrame::Begin(b) => self.on_begin(b),
            DeltaFrame::CopyBlock(op) => self.on_copy_block(op),
            DeltaFrame::WriteBlock(op) => self.on_write_block(op),
            DeltaFrame::WriteChunk(op) => self.on_write_chunk(op),
            DeltaFrame::Commit(c) => self.on_commit(c),
        };
        match res {
            Ok(ev) => {
                self.pending_ack = Some(match ev {
                    DeltaRxEvent::Started { transfer_id, .. } => DeltaAck {
                        status: DeltaStatus::Accepted,
                        transfer_id,
                        detail: 0,
                        bytes_written: 0,
                    },
                    DeltaRxEvent::Progress {
                        transfer_id,
                        next_block,
                        bytes_written,
                    } => DeltaAck {
                        status: DeltaStatus::Applied,
                        transfer_id,
                        detail: next_block,
                        bytes_written,
                    },
                    DeltaRxEvent::Committed {
                        transfer_id,
                        slot,
                        bytes_written,
                    } => DeltaAck {
                        status: DeltaStatus::Committed,
                        transfer_id,
                        detail: u32::from(slot),
                        bytes_written,
                    },
                });
                Ok(ev)
            }
            Err(err) => {
                let tid = match frame {
                    DeltaFrame::Begin(b) => b.transfer_id,
                    DeltaFrame::CopyBlock(op) => op.transfer_id,
                    DeltaFrame::WriteBlock(op) => op.transfer_id,
                    DeltaFrame::WriteChunk(op) => op.transfer_id,
                    DeltaFrame::Commit(c) => c.transfer_id,
                };
                Err(self.abort(tid, err))
            }
        }
    }

    fn abort(&mut self, transfer_id: u32, err: DeltaRxError<G::Error>) -> DeltaRxError<G::Error> {
        let written = self.active.map_or(0, |a| a.bytes_written);
        self.active = None;
        self.slots.abort();
        self.stats.rejected = self.stats.rejected.wrapping_add(1);
        self.pending_ack = Some(DeltaAck {
            status: DeltaStatus::Rejected,
            transfer_id,
            detail: err.code(),
            bytes_written: written,
        });
        err
    }

    fn on_begin(&mut self, b: DeltaBegin) -> Result<DeltaRxEvent, DeltaRxError<G::Error>> {
        let Some(shift) = block_size_shift(b.block_size) else {
            return Err(DeltaRxError::Wire(DeltaError::InvalidBlockSize));
        };
        let active_slot = self.slots.record().active;
        if b.base_sha256 != [0_u8; 32] {
            let cur_digest = self
                .slots
                .record()
                .slots
                .get(usize::from(active_slot))
                .map_or([0_u8; 32], |s| s.digest);
            if cur_digest != b.base_sha256 {
                return Err(DeltaRxError::BaseDigestMismatch);
            }
        }
        self.slots.abort();
        self.slots
            .begin(
                u64::from(b.transfer_id),
                u64::from(b.target_size),
                &b.target_sha256,
            )
            .map_err(DeltaRxError::Slot)?;
        self.active = Some(ActiveDelta {
            transfer_id: b.transfer_id,
            active_slot,
            block_size: u32::from(b.block_size),
            block_shift: shift,
            base_size: b.base_size,
            target_size: b.target_size,
            total_ops: b.total_ops,
            ops_applied: 0,
            next_block: 0,
            bytes_written: 0,
            chunk_off: 0,
            chunk_crc: Crc32c::new(),
        });
        Ok(DeltaRxEvent::Started {
            transfer_id: b.transfer_id,
            target_size: b.target_size,
        })
    }

    fn on_copy_block(&mut self, op: CopyBlock) -> Result<DeltaRxEvent, DeltaRxError<G::Error>> {
        let st = self.active.as_mut().ok_or(DeltaRxError::UnknownTransfer)?;
        if st.transfer_id != op.transfer_id {
            return Err(DeltaRxError::UnknownTransfer);
        }
        if st.chunk_off != 0 || op.dst_block != st.next_block {
            return Err(DeltaRxError::BadBlockOrder);
        }
        let (dst_off, block_len) = st
            .expected_block_len(op.dst_block)
            .ok_or(DeltaRxError::BadBlockOrder)?;
        let src_off = op
            .src_block
            .checked_shl(st.block_shift)
            .ok_or(DeltaRxError::BadBlockOrder)?;
        let src_end = src_off
            .checked_add(block_len)
            .ok_or(DeltaRxError::BadBlockOrder)?;
        if src_end > st.base_size {
            return Err(DeltaRxError::BadBlockOrder);
        }

        let active_slot = st.active_slot;
        let transfer = u64::from(st.transfer_id);
        let mut buf = [0_u8; COPY_CHUNK_BYTES];
        let mut copied = 0_u32;
        while copied < block_len {
            let take = (block_len - copied).min(COPY_CHUNK_BYTES as u32) as usize;
            self.slots
                .flash()
                .read_slot(active_slot, src_off + copied, &mut buf[..take])
                .map_err(DeltaRxError::Flash)?;
            let written = self
                .slots
                .write(transfer, u64::from(dst_off + copied), &buf[..take])
                .map_err(DeltaRxError::Slot)?;
            if written != dst_off + copied + take as u32 {
                return Err(DeltaRxError::BadBlockOrder);
            }
            copied += take as u32;
        }

        st.next_block += 1;
        st.ops_applied += 1;
        st.bytes_written += block_len;
        self.stats.blocks_copied = self.stats.blocks_copied.wrapping_add(1);
        self.stats.bytes_copied = self.stats.bytes_copied.wrapping_add(block_len);
        Ok(DeltaRxEvent::Progress {
            transfer_id: st.transfer_id,
            next_block: st.next_block,
            bytes_written: st.bytes_written,
        })
    }

    fn on_write_block(
        &mut self,
        op: WriteBlock<'_>,
    ) -> Result<DeltaRxEvent, DeltaRxError<G::Error>> {
        let st = self.active.as_mut().ok_or(DeltaRxError::UnknownTransfer)?;
        if st.transfer_id != op.transfer_id {
            return Err(DeltaRxError::UnknownTransfer);
        }
        if st.chunk_off != 0 || op.dst_block != st.next_block {
            return Err(DeltaRxError::BadBlockOrder);
        }
        let (dst_off, block_len) = st
            .expected_block_len(op.dst_block)
            .ok_or(DeltaRxError::BadBlockOrder)?;
        if op.data.len() != block_len as usize {
            return Err(DeltaRxError::BadBlockOrder);
        }

        let written = self
            .slots
            .write(u64::from(st.transfer_id), u64::from(dst_off), op.data)
            .map_err(DeltaRxError::Slot)?;
        if written != dst_off + block_len {
            return Err(DeltaRxError::BadBlockOrder);
        }

        st.next_block += 1;
        st.ops_applied += 1;
        st.bytes_written += block_len;
        self.stats.blocks_written = self.stats.blocks_written.wrapping_add(1);
        self.stats.bytes_written_wire = self.stats.bytes_written_wire.wrapping_add(block_len);
        Ok(DeltaRxEvent::Progress {
            transfer_id: st.transfer_id,
            next_block: st.next_block,
            bytes_written: st.bytes_written,
        })
    }

    fn on_write_chunk(
        &mut self,
        op: WriteChunk<'_>,
    ) -> Result<DeltaRxEvent, DeltaRxError<G::Error>> {
        let st = self.active.as_mut().ok_or(DeltaRxError::UnknownTransfer)?;
        if st.transfer_id != op.transfer_id {
            return Err(DeltaRxError::UnknownTransfer);
        }
        if op.dst_block != st.next_block || op.offset_in_block != st.chunk_off {
            return Err(DeltaRxError::BadBlockOrder);
        }
        let (dst_off, block_len) = st
            .expected_block_len(op.dst_block)
            .ok_or(DeltaRxError::BadBlockOrder)?;
        let chunk_len = op.data.len() as u32;
        let next_off = u32::from(st.chunk_off) + chunk_len;
        if next_off > block_len {
            return Err(DeltaRxError::BadBlockOrder);
        }

        let write_off = dst_off + u32::from(st.chunk_off);
        let written = self
            .slots
            .write(u64::from(st.transfer_id), u64::from(write_off), op.data)
            .map_err(DeltaRxError::Slot)?;
        if written != write_off + chunk_len {
            return Err(DeltaRxError::BadBlockOrder);
        }

        st.chunk_crc.update(op.data);
        st.bytes_written += chunk_len;
        self.stats.bytes_written_wire = self.stats.bytes_written_wire.wrapping_add(chunk_len);
        if next_off == block_len {
            let actual_crc = st.chunk_crc.finish();
            st.chunk_off = 0;
            st.chunk_crc = Crc32c::new();
            if actual_crc != op.block_crc32c {
                return Err(DeltaRxError::Wire(DeltaError::BadBlockCrc));
            }
            st.next_block += 1;
            st.ops_applied += 1;
            self.stats.blocks_written = self.stats.blocks_written.wrapping_add(1);
        } else {
            st.chunk_off = next_off as u16;
        }
        Ok(DeltaRxEvent::Progress {
            transfer_id: st.transfer_id,
            next_block: st.next_block,
            bytes_written: st.bytes_written,
        })
    }

    fn on_commit(&mut self, c: DeltaCommit) -> Result<DeltaRxEvent, DeltaRxError<G::Error>> {
        let st = self.active.ok_or(DeltaRxError::UnknownTransfer)?;
        if st.transfer_id != c.transfer_id {
            return Err(DeltaRxError::UnknownTransfer);
        }
        if st.chunk_off != 0
            || st.bytes_written != st.target_size
            || st.ops_applied != st.total_ops
            || c.expected_ops != st.total_ops
        {
            return Err(DeltaRxError::BadBlockOrder);
        }
        let slot = match self
            .slots
            .commit_checked(u64::from(c.transfer_id), &self.guard)
        {
            Ok(slot) => slot,
            Err(CommitError::Refused(why)) => return Err(DeltaRxError::Slot(why)),
            Err(CommitError::Guard(why)) => return Err(DeltaRxError::Guard(why)),
        };
        self.active = None;
        self.stats.commits_ok = self.stats.commits_ok.wrapping_add(1);
        Ok(DeltaRxEvent::Committed {
            transfer_id: c.transfer_id,
            slot,
            bytes_written: st.bytes_written,
        })
    }

    /// Stages the pending 16-byte [`DeltaAck`] onto `link` as `(topic, field)` when `topic` is
    /// open and `link.is_free()`. Never increments `busy_drops`.
    ///
    /// # Errors
    ///
    /// [`PublishError`] if `topic` is invalid or refused.
    pub fn poll_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        let Some(ack) = self.pending_ack else {
            return Ok(false);
        };
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { .. }) => {}
        }
        if !link.is_free() {
            return Ok(false);
        }
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            DELTA_ACK_LEN,
            |dst| ack.encode(dst).ok().map(|_| ()),
        )?;
        self.pending_ack = None;
        Ok(true)
    }
}
