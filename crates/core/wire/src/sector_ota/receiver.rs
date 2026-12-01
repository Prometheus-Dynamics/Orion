//! Zero-alloc `#![no_std]` [`OtaDeltaReceiver`] state machine with per-sector Castagnoli CRC-32C,
//! selective-ACK bitmask tracking, and whole-target atomic commit gate.

use crate::codec_io::{has_magic, rd_u8, rd_u16, rd_u32};
use crate::{Crc32c, crc32c};

use super::{
    OTA_SECTOR_BYTES, OtaDeltaAck, OtaDeltaAckStatus, OtaDeltaChunkFrame, OtaDeltaError, SectorOp,
    ota_full_chunk_mask,
};

/// Hardware-agnostic `#![no_std]` 4 KiB flash-sector backend for [`OtaDeltaReceiver`].
pub trait SectorFlashBackend {
    /// Reads one 4 KiB sector (`src_sector`) from the currently active base flash slot.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::BackendError`] if `src_sector` is out of bounds or flash read fails.
    fn read_base_sector(
        &self,
        src_sector: u16,
        dst: &mut [u8; OTA_SECTOR_BYTES],
    ) -> Result<(), OtaDeltaError>;

    /// Erases and writes one verified 4 KiB sector (`sector_idx`) into the inactive target slot.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::BackendError`] if `sector_idx` is out of bounds or flash write fails.
    fn write_target_sector(
        &mut self,
        sector_idx: u16,
        data: &[u8; OTA_SECTOR_BYTES],
    ) -> Result<(), OtaDeltaError>;

    /// Reads back one 4 KiB sector (`sector_idx`) from the inactive target slot for whole-target
    /// Castagnoli CRC-32C verification at the atomic commit gate.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::BackendError`] if `sector_idx` is out of bounds or flash read fails.
    fn read_target_sector(
        &self,
        sector_idx: u16,
        dst: &mut [u8; OTA_SECTOR_BYTES],
    ) -> Result<(), OtaDeltaError>;

    /// Atomically commits the verified target slot after whole-target CRC-32C passes.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::BackendError`] if commit fails.
    fn commit(
        &mut self,
        session_id: u32,
        total_sectors: u16,
        target_crc32c: u32,
    ) -> Result<(), OtaDeltaError>;

    /// Aborts any uncommitted staging state while leaving the active slot untouched.
    fn abort(&mut self);
}

/// Zero-alloc `#![no_std]` in-memory 4 KiB dual-slot flash backend for host tests and simulation.
#[derive(Clone, Debug)]
pub struct MemSectorFlash<const MAX_SECTORS: usize> {
    /// Active base image sectors.
    pub base: [[u8; OTA_SECTOR_BYTES]; MAX_SECTORS],
    /// Inactive target staging sectors.
    pub target: [[u8; OTA_SECTOR_BYTES]; MAX_SECTORS],
    /// Committed `(session_id, total_sectors, target_crc32c)` once atomic commit gate passes.
    pub committed: Option<(u32, u16, u32)>,
    /// Number of verified 4 KiB sectors written to `target`.
    pub target_writes: u32,
    /// Number of times `abort()` was invoked.
    pub aborts: u32,
}

impl<const MAX_SECTORS: usize> MemSectorFlash<MAX_SECTORS> {
    /// Creates an in-memory backend preloaded with `base` sectors and erased (`0xFF`) target slot.
    #[must_use]
    pub const fn new(base: [[u8; OTA_SECTOR_BYTES]; MAX_SECTORS]) -> Self {
        Self {
            base,
            target: [[0xFF_u8; OTA_SECTOR_BYTES]; MAX_SECTORS],
            committed: None,
            target_writes: 0,
            aborts: 0,
        }
    }
}

impl<const MAX_SECTORS: usize> SectorFlashBackend for MemSectorFlash<MAX_SECTORS> {
    fn read_base_sector(
        &self,
        src_sector: u16,
        dst: &mut [u8; OTA_SECTOR_BYTES],
    ) -> Result<(), OtaDeltaError> {
        let Some(sec) = self.base.get(usize::from(src_sector)) else {
            return Err(OtaDeltaError::BackendError);
        };
        dst.copy_from_slice(sec);
        Ok(())
    }

    fn write_target_sector(
        &mut self,
        sector_idx: u16,
        data: &[u8; OTA_SECTOR_BYTES],
    ) -> Result<(), OtaDeltaError> {
        let Some(sec) = self.target.get_mut(usize::from(sector_idx)) else {
            return Err(OtaDeltaError::BackendError);
        };
        sec.copy_from_slice(data);
        self.target_writes = self.target_writes.wrapping_add(1);
        Ok(())
    }

    fn read_target_sector(
        &self,
        sector_idx: u16,
        dst: &mut [u8; OTA_SECTOR_BYTES],
    ) -> Result<(), OtaDeltaError> {
        let Some(sec) = self.target.get(usize::from(sector_idx)) else {
            return Err(OtaDeltaError::BackendError);
        };
        dst.copy_from_slice(sec);
        Ok(())
    }

    fn commit(
        &mut self,
        session_id: u32,
        total_sectors: u16,
        target_crc32c: u32,
    ) -> Result<(), OtaDeltaError> {
        self.committed = Some((session_id, total_sectors, target_crc32c));
        Ok(())
    }

    fn abort(&mut self) {
        self.aborts = self.aborts.wrapping_add(1);
    }
}

/// Outcome returned by [`OtaDeltaReceiver::push_bytes`] and [`OtaDeltaReceiver::push`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtaDeltaEvent {
    /// One `WriteData` chunk staged; sector still awaiting remaining chunks.
    ChunkStaged {
        /// Active session identifier.
        session_id: u32,
        /// Active sector index.
        sector_idx: u16,
        /// Received chunk bitmask for `sector_idx`.
        received_chunk_mask: u16,
        /// Missing chunk bitmask for `sector_idx`.
        missing_chunk_mask: u16,
    },
    /// One 4 KiB sector verified (`sector_crc32c`) and written to the target flash slot.
    SectorCompleted {
        /// Active session identifier.
        session_id: u32,
        /// Completed sector index.
        sector_idx: u16,
        /// Operation that reconstructed the sector.
        op: SectorOp,
        /// Total verified sectors completed in this session.
        sectors_done: u16,
    },
    /// Duplicate chunk for an already-received chunk, completed sector, or committed session.
    DuplicateIgnored {
        /// Session identifier.
        session_id: u32,
        /// Sector index.
        sector_idx: u16,
    },
    /// Chunk arrived for another sector while an earlier sector is still missing chunks;
    /// selective `NackChunk` queued so sender retransmits the missing chunk(s) first.
    SelectiveNack {
        /// Active session identifier.
        session_id: u32,
        /// Incomplete sector needing retransmit.
        sector_idx: u16,
        /// Missing chunk bitmask for `sector_idx`.
        missing_chunk_mask: u16,
    },
    /// All sectors verified and whole-target Castagnoli CRC-32C passed atomic commit gate.
    Committed {
        /// Committed session identifier.
        session_id: u32,
        /// Total verified 4 KiB sectors in the target image.
        total_sectors: u16,
        /// Verified whole-target Castagnoli CRC-32C.
        target_crc32c: u32,
    },
}

/// Cumulative statistics maintained by [`OtaDeltaReceiver`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OtaDeltaRxStats {
    /// Valid `"OD"` v1 frames accepted.
    pub chunks_ok: u32,
    /// Duplicate chunks ignored idempotently.
    pub dup_chunks: u32,
    /// Sectors reconstructed locally via [`SectorOp::CopyBase`].
    pub sectors_copied: u32,
    /// Sectors erased to `0xFF` via [`SectorOp::EraseFF`].
    pub sectors_erased: u32,
    /// Modified sectors written via [`SectorOp::WriteData`].
    pub sectors_written: u32,
    /// Wire chunks rejected due to bad Castagnoli CRC-32C or malformed encoding.
    pub bad_chunk_crc: u32,
    /// Reassembled sectors rejected due to per-sector Castagnoli CRC-32C mismatch.
    pub bad_sector_crc: u32,
    /// Sessions refused at the atomic commit gate due to whole-target CRC-32C mismatch.
    pub bad_target_crc: u32,
    /// Selective NACKs emitted requesting missing chunk retransmit.
    pub selective_nacks: u32,
    /// Sessions that passed whole-target CRC-32C and committed atomically.
    pub commits_ok: u32,
}

impl OtaDeltaRxStats {
    /// Zeroed counters, usable in `const` constructors.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            chunks_ok: 0,
            dup_chunks: 0,
            sectors_copied: 0,
            sectors_erased: 0,
            sectors_written: 0,
            bad_chunk_crc: 0,
            bad_sector_crc: 0,
            bad_target_crc: 0,
            selective_nacks: 0,
            commits_ok: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct ActiveSector {
    sector_idx: u16,
    sector_crc32c: u32,
    chunk_count: u8,
    rx_mask: u16,
    bytes_written: usize,
}

#[derive(Clone, Copy, Debug)]
struct ActiveSession {
    session_id: u32,
    total_sectors: u16,
    target_crc32c: u32,
    sectors_done: u16,
}

/// Zero-alloc `#![no_std]` 4 KiB sector-delta OTA receiver with selective-ACK chunk bitmasks and
/// whole-target atomic commit gate.
#[derive(Clone, Debug)]
pub struct OtaDeltaReceiver<const MAX_SECTORS: usize> {
    node_id: u32,
    sector_buf: [u8; OTA_SECTOR_BYTES],
    sector_done: [bool; MAX_SECTORS],
    session: Option<ActiveSession>,
    active_sector: Option<ActiveSector>,
    committed_session: Option<(u32, u16, u32)>,
    pending_ack: Option<OtaDeltaAck>,
    stats: OtaDeltaRxStats,
}

impl<const MAX_SECTORS: usize> OtaDeltaReceiver<MAX_SECTORS> {
    /// Creates an idle receiver for `node_id` (`!= 0`).
    #[must_use]
    pub const fn new(node_id: u32) -> Self {
        Self {
            node_id,
            sector_buf: [0_u8; OTA_SECTOR_BYTES],
            sector_done: [false; MAX_SECTORS],
            session: None,
            active_sector: None,
            committed_session: None,
            pending_ack: None,
            stats: OtaDeltaRxStats::new(),
        }
    }

    /// Configured MCU `node_id`.
    #[must_use]
    pub const fn node_id(&self) -> u32 {
        self.node_id
    }

    /// Cumulative receiver statistics.
    #[must_use]
    pub const fn stats(&self) -> OtaDeltaRxStats {
        self.stats
    }

    /// Returns `(session_id, total_sectors, target_crc32c)` of the last committed session.
    #[must_use]
    pub const fn committed_session(&self) -> Option<(u32, u16, u32)> {
        self.committed_session
    }

    /// Latest queued [`OtaDeltaAck`] waiting for transmission.
    #[must_use]
    pub const fn pending_ack(&self) -> Option<OtaDeltaAck> {
        self.pending_ack
    }

    /// Takes and clears the latest queued [`OtaDeltaAck`].
    pub fn take_pending_ack(&mut self) -> Option<OtaDeltaAck> {
        self.pending_ack.take()
    }

    /// Resets any in-progress session state (preserving cumulative stats and `committed_session`).
    pub fn reset_session(&mut self) {
        self.session = None;
        self.active_sector = None;
        self.sector_done.fill(false);
    }

    /// Decodes one raw `"OD"` v1 frame fail-closed and feeds it to [`Self::push`].
    ///
    /// On wire/CRC corruption, emits a selective [`OtaDeltaAckStatus::NackChunk`] for any active
    /// incomplete sector so the sender can immediately retransmit missing chunk(s).
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError`].
    pub fn push_bytes(
        &mut self,
        bytes: &[u8],
        backend: &mut impl SectorFlashBackend,
    ) -> Result<OtaDeltaEvent, OtaDeltaError> {
        let frame = match OtaDeltaChunkFrame::decode(bytes) {
            Ok(f) => f,
            Err(err) => {
                self.stats.bad_chunk_crc = self.stats.bad_chunk_crc.wrapping_add(1);
                self.stats.selective_nacks = self.stats.selective_nacks.wrapping_add(1);
                self.queue_nack_for_corrupt_wire(bytes, err);
                return Err(err);
            }
        };
        self.push(frame, backend)
    }

    /// Applies one validated `"OD"` v1 [`OtaDeltaChunkFrame`] against `backend`.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError`].
    pub fn push(
        &mut self,
        frame: OtaDeltaChunkFrame<'_>,
        backend: &mut impl SectorFlashBackend,
    ) -> Result<OtaDeltaEvent, OtaDeltaError> {
        let h = frame.header;
        if usize::from(h.total_sectors) > MAX_SECTORS {
            self.queue_rejected(
                h.session_id,
                h.sector_idx,
                h.tx_seq,
                OtaDeltaError::TooManySectors,
            );
            return Err(OtaDeltaError::TooManySectors);
        }

        // Idempotent handling if a duplicate chunk arrives after this session already committed.
        if let Some((cid, ctot, ccrc)) = self.committed_session
            && cid == h.session_id
        {
            self.stats.dup_chunks = self.stats.dup_chunks.wrapping_add(1);
            self.pending_ack = Some(OtaDeltaAck {
                status: OtaDeltaAckStatus::Committed,
                node_id: self.node_id,
                session_id: cid,
                sector_idx: h.sector_idx,
                sectors_done: ctot,
                received_chunk_mask: ota_full_chunk_mask(h.chunk_count),
                missing_chunk_mask: 0,
                last_tx_seq: h.tx_seq,
                detail: ccrc,
            });
            return Ok(OtaDeltaEvent::DuplicateIgnored {
                session_id: cid,
                sector_idx: h.sector_idx,
            });
        }

        // Start or validate active session.
        match self.session {
            None => self.start_session(h.session_id, h.total_sectors, h.target_crc32c),
            Some(sess) if sess.session_id != h.session_id => {
                backend.abort();
                self.start_session(h.session_id, h.total_sectors, h.target_crc32c);
            }
            Some(sess) => {
                if sess.total_sectors != h.total_sectors || sess.target_crc32c != h.target_crc32c {
                    self.queue_rejected(
                        h.session_id,
                        h.sector_idx,
                        h.tx_seq,
                        OtaDeltaError::InvalidHeader,
                    );
                    return Err(OtaDeltaError::InvalidHeader);
                }
            }
        }

        let sec_idx = usize::from(h.sector_idx);
        let sess = self.session.expect("session initialized");
        if self.sector_done.get(sec_idx).copied().unwrap_or(false) {
            self.stats.dup_chunks = self.stats.dup_chunks.wrapping_add(1);
            self.pending_ack = Some(OtaDeltaAck {
                status: OtaDeltaAckStatus::SectorComplete,
                node_id: self.node_id,
                session_id: sess.session_id,
                sector_idx: h.sector_idx,
                sectors_done: sess.sectors_done,
                received_chunk_mask: ota_full_chunk_mask(h.chunk_count),
                missing_chunk_mask: 0,
                last_tx_seq: h.tx_seq,
                detail: 0,
            });
            return Ok(OtaDeltaEvent::DuplicateIgnored {
                session_id: sess.session_id,
                sector_idx: h.sector_idx,
            });
        }

        // If another sector is still partially staged, emit a selective NACK naming the incomplete
        // sector's exact missing chunk bitmask instead of discarding its staged bytes.
        if let Some(act) = self.active_sector
            && act.sector_idx != h.sector_idx
        {
            let full = ota_full_chunk_mask(act.chunk_count);
            let missing = full & !act.rx_mask;
            self.stats.selective_nacks = self.stats.selective_nacks.wrapping_add(1);
            self.pending_ack = Some(OtaDeltaAck {
                status: OtaDeltaAckStatus::NackChunk,
                node_id: self.node_id,
                session_id: sess.session_id,
                sector_idx: act.sector_idx,
                sectors_done: sess.sectors_done,
                received_chunk_mask: act.rx_mask,
                missing_chunk_mask: missing,
                last_tx_seq: h.tx_seq,
                detail: 0,
            });
            return Ok(OtaDeltaEvent::SelectiveNack {
                session_id: sess.session_id,
                sector_idx: act.sector_idx,
                missing_chunk_mask: missing,
            });
        }

        match h.op {
            SectorOp::CopyBase => {
                backend.read_base_sector(h.src_sector, &mut self.sector_buf)?;
                if crc32c(&self.sector_buf) != h.sector_crc32c {
                    self.stats.bad_sector_crc = self.stats.bad_sector_crc.wrapping_add(1);
                    self.queue_bad_sector_nack(
                        h.session_id,
                        h.sector_idx,
                        sess.sectors_done,
                        1,
                        h.tx_seq,
                    );
                    return Err(OtaDeltaError::BadSectorCrc);
                }
                self.stats.chunks_ok = self.stats.chunks_ok.wrapping_add(1);
                self.stats.sectors_copied = self.stats.sectors_copied.wrapping_add(1);
                self.finalize_sector(h.sector_idx, SectorOp::CopyBase, 1, h.tx_seq, backend)
            }
            SectorOp::EraseFF => {
                self.sector_buf.fill(0xFF);
                if crc32c(&self.sector_buf) != h.sector_crc32c {
                    self.stats.bad_sector_crc = self.stats.bad_sector_crc.wrapping_add(1);
                    self.queue_bad_sector_nack(
                        h.session_id,
                        h.sector_idx,
                        sess.sectors_done,
                        1,
                        h.tx_seq,
                    );
                    return Err(OtaDeltaError::BadSectorCrc);
                }
                self.stats.chunks_ok = self.stats.chunks_ok.wrapping_add(1);
                self.stats.sectors_erased = self.stats.sectors_erased.wrapping_add(1);
                self.finalize_sector(h.sector_idx, SectorOp::EraseFF, 1, h.tx_seq, backend)
            }
            SectorOp::WriteData => self.apply_write_chunk(frame, backend),
        }
    }

    fn apply_write_chunk(
        &mut self,
        frame: OtaDeltaChunkFrame<'_>,
        backend: &mut impl SectorFlashBackend,
    ) -> Result<OtaDeltaEvent, OtaDeltaError> {
        let h = frame.header;
        let sess = self.session.expect("session initialized");

        let act = match self.active_sector.as_mut() {
            Some(act) => {
                if act.sector_crc32c != h.sector_crc32c || act.chunk_count != h.chunk_count {
                    self.active_sector = None;
                    self.stats.bad_sector_crc = self.stats.bad_sector_crc.wrapping_add(1);
                    self.queue_bad_sector_nack(
                        h.session_id,
                        h.sector_idx,
                        sess.sectors_done,
                        h.chunk_count,
                        h.tx_seq,
                    );
                    return Err(OtaDeltaError::InvalidHeader);
                }
                act
            }
            None => self.active_sector.insert(ActiveSector {
                sector_idx: h.sector_idx,
                sector_crc32c: h.sector_crc32c,
                chunk_count: h.chunk_count,
                rx_mask: 0,
                bytes_written: 0,
            }),
        };

        let full = ota_full_chunk_mask(act.chunk_count);
        let bit = 1_u16 << h.chunk_idx;
        if (act.rx_mask & bit) != 0 {
            let rx_mask = act.rx_mask;
            self.stats.dup_chunks = self.stats.dup_chunks.wrapping_add(1);
            self.pending_ack = Some(OtaDeltaAck {
                status: OtaDeltaAckStatus::ChunkAck,
                node_id: self.node_id,
                session_id: sess.session_id,
                sector_idx: h.sector_idx,
                sectors_done: sess.sectors_done,
                received_chunk_mask: rx_mask,
                missing_chunk_mask: full & !rx_mask,
                last_tx_seq: h.tx_seq,
                detail: 0,
            });
            return Ok(OtaDeltaEvent::DuplicateIgnored {
                session_id: sess.session_id,
                sector_idx: h.sector_idx,
            });
        }

        let start = usize::from(h.chunk_offset);
        let end = start.saturating_add(frame.payload.len());
        let Some(dst) = self.sector_buf.get_mut(start..end) else {
            return Err(OtaDeltaError::InvalidHeader);
        };
        dst.copy_from_slice(frame.payload);
        act.rx_mask |= bit;
        act.bytes_written += frame.payload.len();
        let rx_mask = act.rx_mask;
        let bytes_written = act.bytes_written;
        let want_crc = act.sector_crc32c;
        self.stats.chunks_ok = self.stats.chunks_ok.wrapping_add(1);

        if rx_mask != full {
            let missing = full & !rx_mask;
            self.pending_ack = Some(OtaDeltaAck {
                status: OtaDeltaAckStatus::ChunkAck,
                node_id: self.node_id,
                session_id: sess.session_id,
                sector_idx: h.sector_idx,
                sectors_done: sess.sectors_done,
                received_chunk_mask: rx_mask,
                missing_chunk_mask: missing,
                last_tx_seq: h.tx_seq,
                detail: 0,
            });
            return Ok(OtaDeltaEvent::ChunkStaged {
                session_id: sess.session_id,
                sector_idx: h.sector_idx,
                received_chunk_mask: rx_mask,
                missing_chunk_mask: missing,
            });
        }

        // All chunks of this 4 KiB sector arrived: verify exact byte count + per-sector CRC-32C!
        self.active_sector = None;
        if bytes_written != OTA_SECTOR_BYTES || crc32c(&self.sector_buf) != want_crc {
            self.stats.bad_sector_crc = self.stats.bad_sector_crc.wrapping_add(1);
            self.queue_bad_sector_nack(
                h.session_id,
                h.sector_idx,
                sess.sectors_done,
                h.chunk_count,
                h.tx_seq,
            );
            return Err(OtaDeltaError::BadSectorCrc);
        }

        self.stats.sectors_written = self.stats.sectors_written.wrapping_add(1);
        self.finalize_sector(
            h.sector_idx,
            SectorOp::WriteData,
            h.chunk_count,
            h.tx_seq,
            backend,
        )
    }

    fn finalize_sector(
        &mut self,
        sector_idx: u16,
        op: SectorOp,
        chunk_count: u8,
        tx_seq: u32,
        backend: &mut impl SectorFlashBackend,
    ) -> Result<OtaDeltaEvent, OtaDeltaError> {
        backend.write_target_sector(sector_idx, &self.sector_buf)?;
        if let Some(done) = self.sector_done.get_mut(usize::from(sector_idx)) {
            *done = true;
        }

        let sess = self.session.as_mut().expect("session active");
        sess.sectors_done += 1;
        let session_id = sess.session_id;
        let sectors_done = sess.sectors_done;
        let total_sectors = sess.total_sectors;
        let expected_target_crc = sess.target_crc32c;

        if sectors_done < total_sectors {
            self.pending_ack = Some(OtaDeltaAck {
                status: OtaDeltaAckStatus::SectorComplete,
                node_id: self.node_id,
                session_id,
                sector_idx,
                sectors_done,
                received_chunk_mask: ota_full_chunk_mask(chunk_count),
                missing_chunk_mask: 0,
                last_tx_seq: tx_seq,
                detail: 0,
            });
            return Ok(OtaDeltaEvent::SectorCompleted {
                session_id,
                sector_idx,
                op,
                sectors_done,
            });
        }

        // Atomic commit gate: read back all target sectors and verify whole-target CRC-32C!
        let mut whole_crc = Crc32c::new();
        for idx in 0..total_sectors {
            backend.read_target_sector(idx, &mut self.sector_buf)?;
            whole_crc.update(&self.sector_buf);
        }
        let actual_target_crc = whole_crc.finish();
        if actual_target_crc != expected_target_crc {
            self.stats.bad_target_crc = self.stats.bad_target_crc.wrapping_add(1);
            self.reset_session();
            backend.abort();
            self.queue_rejected(session_id, sector_idx, tx_seq, OtaDeltaError::BadTargetCrc);
            return Err(OtaDeltaError::BadTargetCrc);
        }

        backend.commit(session_id, total_sectors, actual_target_crc)?;
        self.reset_session();
        self.committed_session = Some((session_id, total_sectors, actual_target_crc));
        self.stats.commits_ok = self.stats.commits_ok.wrapping_add(1);
        self.pending_ack = Some(OtaDeltaAck {
            status: OtaDeltaAckStatus::Committed,
            node_id: self.node_id,
            session_id,
            sector_idx,
            sectors_done,
            received_chunk_mask: ota_full_chunk_mask(chunk_count),
            missing_chunk_mask: 0,
            last_tx_seq: tx_seq,
            detail: actual_target_crc,
        });
        Ok(OtaDeltaEvent::Committed {
            session_id,
            total_sectors,
            target_crc32c: actual_target_crc,
        })
    }

    fn start_session(&mut self, session_id: u32, total_sectors: u16, target_crc32c: u32) {
        self.reset_session();
        self.session = Some(ActiveSession {
            session_id,
            total_sectors,
            target_crc32c,
            sectors_done: 0,
        });
    }

    fn queue_bad_sector_nack(
        &mut self,
        session_id: u32,
        sector_idx: u16,
        sectors_done: u16,
        chunk_count: u8,
        tx_seq: u32,
    ) {
        self.stats.selective_nacks = self.stats.selective_nacks.wrapping_add(1);
        self.pending_ack = Some(OtaDeltaAck {
            status: OtaDeltaAckStatus::NackChunk,
            node_id: self.node_id,
            session_id,
            sector_idx,
            sectors_done,
            received_chunk_mask: 0,
            missing_chunk_mask: ota_full_chunk_mask(chunk_count),
            last_tx_seq: tx_seq,
            detail: OtaDeltaError::BadSectorCrc.code(),
        });
    }

    fn queue_nack_for_corrupt_wire(&mut self, raw: &[u8], err: OtaDeltaError) {
        let (session_id, sectors_done) = match self.session {
            Some(s) => (s.session_id, s.sectors_done),
            None => (0, 0),
        };
        // If a sector is already partially staged, report its exact missing chunk mask; otherwise
        // hint sector 0 / chunk 0 so the sender knows a wire drop/corruption happened.
        let (sector_idx, rx_mask, miss_mask) = match self.active_sector {
            Some(act) => {
                let full = ota_full_chunk_mask(act.chunk_count);
                (act.sector_idx, act.rx_mask, full & !act.rx_mask)
            }
            None => {
                // Best-effort hint from unverified header if header bytes are intact and match
                // active session; only used as a NACK hint, never trusted for state mutation.
                if has_magic(raw, *b"OD")
                    && let Some(hint_sec) = rd_u16(raw, 18)
                    && let Some(raw_cnt) = rd_u8(raw, 27)
                {
                    let hint_cnt = raw_cnt.clamp(1, 16);
                    (hint_sec, 0, ota_full_chunk_mask(hint_cnt))
                } else {
                    (0, 0, 1)
                }
            }
        };
        let last_tx_seq = rd_u32(raw, 28).unwrap_or(0);
        self.pending_ack = Some(OtaDeltaAck {
            status: OtaDeltaAckStatus::NackChunk,
            node_id: self.node_id,
            session_id,
            sector_idx,
            sectors_done,
            received_chunk_mask: rx_mask,
            missing_chunk_mask: miss_mask,
            last_tx_seq,
            detail: err.code(),
        });
    }

    fn queue_rejected(
        &mut self,
        session_id: u32,
        sector_idx: u16,
        tx_seq: u32,
        err: OtaDeltaError,
    ) {
        self.pending_ack = Some(OtaDeltaAck {
            status: OtaDeltaAckStatus::Rejected,
            node_id: self.node_id,
            session_id,
            sector_idx,
            sectors_done: self.session.map_or(0, |s| s.sectors_done),
            received_chunk_mask: 0,
            missing_chunk_mask: 0,
            last_tx_seq: tx_seq,
            detail: err.code(),
        });
    }
}
