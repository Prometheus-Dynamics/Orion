//! Zero-alloc `#![no_std]` 4 KiB sector-delta OTA publisher (`SectorOtaPublisher`) and subscriber
//! (`SectorOtaSubscriber`) over `"OD"` v1 [`OtaDeltaChunkFrame`] and `"OA"` v1 [`OtaDeltaAck`].
//!
//! - [`SectorOtaPublisher`]: streams 4 KiB flash-sector delta plans ([`SectorOp::CopyBase`],
//!   [`SectorOp::EraseFF`], [`SectorOp::WriteData`]) in `<= 1024 B` chunks straight into a [`Link`]
//!   send buffer on `Lane::Bulk`, tracking per-peer selective-ACK bitmasks and retransmitting only
//!   missing or corrupted chunks without redundant retransmit storms.
//! - [`SectorOtaSubscriber`]: wraps [`OtaDeltaReceiver`] with a fixed 16-slot ACK ring so rapid
//!   chunk bursts never lose selective ACKs, `SectorComplete`, `Committed`, or `Rejected` replies.
//!
//! Zero heap allocation, zero `unsafe`, zero floating-point, zero integer division.

use orion_device_core::Link;
use orion_msg_topics::SampleFlags;
pub use orion_wire::sector_ota::{
    MemSectorFlash, OTA_ACK_LEN, OTA_CHUNK_MAX_PAYLOAD, OTA_SECTOR_BYTES, OTA_SECTOR_MAX_CHUNKS,
    OtaDeltaAck, OtaDeltaAckStatus, OtaDeltaChunkFrame, OtaDeltaChunkHeader, OtaDeltaError,
    OtaDeltaEvent, OtaDeltaReceiver, OtaDeltaRxStats, SectorDeltaPlan, SectorFlashBackend,
    SectorOp, SectorPlanEntry, compute_ota_chunk_count, ota_chunk_wire_len, ota_full_chunk_mask,
};

use crate::{PublishError, TopicState, Topics};

const ACK_RING_CAP: usize = 16;

/// Cumulative counters kept by [`SectorOtaPublisher`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SectorOtaPubStats {
    /// Total `"OD"` v1 frames staged onto a [`Link`].
    pub chunks_sent: u32,
    /// Selective-ACK or NACK-triggered single-chunk retransmissions.
    pub retransmits: u32,
    /// Timeout-triggered fallback retransmissions.
    pub timeout_retransmits: u32,
    /// Valid `"OA"` v1 ACKs ingested from peers.
    pub acks_ok: u32,
    /// Malformed or bad-CRC `"OA"` v1 ACKs rejected fail-closed.
    pub acks_bad: u32,
    /// Chunk transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
    /// Chunk transmits skipped because `poll_wanted` saw zero subscribers.
    pub no_sub_skips: u32,
    /// Simulated fault drops injected via [`SectorOtaPublisher::inject_drop_once`].
    pub injected_drops: u32,
    /// Simulated wire bit-flips injected via [`SectorOtaPublisher::inject_tamper_once`].
    pub injected_tampers: u32,
}

#[derive(Clone, Copy, Debug, Default)]
struct PeerState {
    node_id: u32,
    cur_sector_rx_mask: u16,
    cur_sector_done: bool,
    sectors_done: u16,
    committed: bool,
    rejected: bool,
    last_detail: u32,
}

/// Zero-alloc `#![no_std]` fleet sector-delta OTA publisher with selective-ACK chunk retry.
#[derive(Clone, Debug)]
pub struct SectorOtaPublisher<const MAX_SECTORS: usize, const MAX_PEERS: usize> {
    session_id: u32,
    total_sectors: u16,
    target_crc32c: u32,
    max_chunk_bytes: usize,
    chunk_count: u8,
    entries: [SectorPlanEntry; MAX_SECTORS],
    expected_peers: usize,
    peers: [PeerState; MAX_PEERS],
    peer_count: usize,
    cur_sector: u16,
    pending_mask: u16,
    chunk_last_tx_seq: [u32; OTA_SECTOR_MAX_CHUNKS],
    next_tx_seq: u32,
    last_tx_ms: u32,
    retry_timeout_ms: u32,
    drop_once: Option<(u16, u8)>,
    tamper_once: Option<(u16, u8)>,
    stats: SectorOtaPubStats,
}

impl<const MAX_SECTORS: usize, const MAX_PEERS: usize> SectorOtaPublisher<MAX_SECTORS, MAX_PEERS> {
    /// Starts a sector-delta OTA broadcast session for `plan` targeting `expected_peers` MCUs.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError::InvalidHeader`] if `session_id == 0`, `expected_peers == 0`,
    /// `expected_peers > MAX_PEERS`, or `max_chunk_bytes` is invalid (`1..=1024`, `<= 16` chunks).
    pub fn new(
        session_id: u32,
        plan: SectorDeltaPlan<MAX_SECTORS>,
        expected_peers: usize,
        max_chunk_bytes: usize,
        retry_timeout_ms: u32,
    ) -> Result<Self, OtaDeltaError> {
        if session_id == 0
            || plan.total_sectors == 0
            || usize::from(plan.total_sectors) > MAX_SECTORS
            || expected_peers == 0
            || expected_peers > MAX_PEERS
        {
            return Err(OtaDeltaError::InvalidHeader);
        }
        let Some(chunk_count) = compute_ota_chunk_count(max_chunk_bytes) else {
            return Err(OtaDeltaError::InvalidHeader);
        };
        let init_mask = sector_mask_for_op(plan.entries[0].op, chunk_count);
        Ok(Self {
            session_id,
            total_sectors: plan.total_sectors,
            target_crc32c: plan.target_crc32c,
            max_chunk_bytes,
            chunk_count,
            entries: plan.entries,
            expected_peers,
            peers: [PeerState::default(); MAX_PEERS],
            peer_count: 0,
            cur_sector: 0,
            pending_mask: init_mask,
            chunk_last_tx_seq: [0_u32; OTA_SECTOR_MAX_CHUNKS],
            next_tx_seq: 1,
            last_tx_ms: 0,
            retry_timeout_ms: if retry_timeout_ms == 0 {
                20
            } else {
                retry_timeout_ms
            },
            drop_once: None,
            tamper_once: None,
            stats: SectorOtaPubStats::default(),
        })
    }

    /// Configures a one-shot simulated chunk drop for `(sector_idx, chunk_idx)` on first pass.
    pub fn inject_drop_once(&mut self, sector_idx: u16, chunk_idx: u8) {
        self.drop_once = Some((sector_idx, chunk_idx));
    }

    /// Configures a one-shot simulated wire bit-flip for `(sector_idx, chunk_idx)` on first pass.
    pub fn inject_tamper_once(&mut self, sector_idx: u16, chunk_idx: u8) {
        self.tamper_once = Some((sector_idx, chunk_idx));
    }

    /// Session identifier.
    #[must_use]
    pub const fn session_id(&self) -> u32 {
        self.session_id
    }

    /// Expected whole-target Castagnoli CRC-32C.
    #[must_use]
    pub const fn target_crc32c(&self) -> u32 {
        self.target_crc32c
    }

    /// Cumulative publisher counters.
    #[must_use]
    pub const fn stats(&self) -> SectorOtaPubStats {
        self.stats
    }

    /// Number of peers that have acknowledged [`OtaDeltaAckStatus::Committed`].
    #[must_use]
    pub fn committed_peers(&self) -> usize {
        self.peers[..self.peer_count]
            .iter()
            .filter(|p| p.committed)
            .count()
    }

    /// Number of peers that acknowledged [`OtaDeltaAckStatus::Rejected`].
    #[must_use]
    pub fn rejected_peers(&self) -> usize {
        self.peers[..self.peer_count]
            .iter()
            .filter(|p| p.rejected)
            .count()
    }

    /// Returns `true` once all `expected_peers` have atomically committed this session.
    #[must_use]
    pub fn all_committed(&self) -> bool {
        self.committed_peers() >= self.expected_peers
    }

    /// Returns `true` once all `expected_peers` have either committed or rejected this session.
    #[must_use]
    pub fn all_finished(&self) -> bool {
        self.peers[..self.peer_count]
            .iter()
            .filter(|p| p.committed || p.rejected)
            .count()
            >= self.expected_peers
    }

    /// Ingests one raw 32-byte `"OA"` v1 [`OtaDeltaAck`] payload, updating per-peer selective-ACK
    /// state and queuing any dropped/corrupted chunks for immediate retransmit.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError`].
    pub fn ingest_ack(&mut self, payload: &[u8]) -> Result<OtaDeltaAck, OtaDeltaError> {
        let ack = match OtaDeltaAck::decode(payload) {
            Ok(a) => a,
            Err(err) => {
                self.stats.acks_bad = self.stats.acks_bad.wrapping_add(1);
                return Err(err);
            }
        };
        self.stats.acks_ok = self.stats.acks_ok.wrapping_add(1);
        if ack.session_id != 0 && ack.session_id != self.session_id {
            return Ok(ack);
        }

        let pidx = self.find_or_insert_peer(ack.node_id);
        if let Some(idx) = pidx {
            let peer = &mut self.peers[idx];
            match ack.status {
                OtaDeltaAckStatus::Committed => {
                    peer.committed = true;
                    peer.cur_sector_done = true;
                    peer.sectors_done = ack.sectors_done;
                    peer.last_detail = ack.detail;
                }
                OtaDeltaAckStatus::Rejected => {
                    peer.rejected = true;
                    peer.cur_sector_done = true;
                    peer.last_detail = ack.detail;
                }
                OtaDeltaAckStatus::SectorComplete => {
                    if ack.sector_idx == self.cur_sector {
                        peer.cur_sector_done = true;
                        peer.cur_sector_rx_mask = ack.received_chunk_mask;
                    }
                    if ack.sectors_done > peer.sectors_done {
                        peer.sectors_done = ack.sectors_done;
                    }
                }
                OtaDeltaAckStatus::ChunkAck => {
                    if ack.sector_idx == self.cur_sector {
                        peer.cur_sector_rx_mask |= ack.received_chunk_mask;
                        self.queue_dropped_chunks_before(ack.missing_chunk_mask, ack.last_tx_seq);
                    }
                }
                OtaDeltaAckStatus::NackChunk => {
                    if ack.sector_idx == self.cur_sector {
                        peer.cur_sector_rx_mask |= ack.received_chunk_mask;
                        self.queue_nacked_chunks(ack.missing_chunk_mask, ack.last_tx_seq);
                    }
                }
            }
        }

        self.maybe_advance_sector();
        Ok(ack)
    }

    /// Stages the next `"OD"` v1 chunk directly into `link` when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    #[allow(clippy::too_many_arguments)]
    pub fn poll_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        target_sectors: &[[u8; OTA_SECTOR_BYTES]],
        now_ms: u32,
        timestamp_us: u64,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_inner(
            topics,
            link,
            target,
            target_sectors,
            now_ms,
            timestamp_us,
            host_time_ns,
            true,
        )
    }

    /// Stages the next `"OD"` v1 chunk directly into `link` when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    #[allow(clippy::too_many_arguments)]
    pub fn poll<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        target_sectors: &[[u8; OTA_SECTOR_BYTES]],
        now_ms: u32,
        timestamp_us: u64,
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_inner(
            topics,
            link,
            target,
            target_sectors,
            now_ms,
            timestamp_us,
            host_time_ns,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn poll_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        target_sectors: &[[u8; OTA_SECTOR_BYTES]],
        now_ms: u32,
        timestamp_us: u64,
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.all_finished() || self.cur_sector >= self.total_sectors {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    self.stats.no_sub_skips = self.stats.no_sub_skips.wrapping_add(1);
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.stats.busy_skips = self.stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }

        self.maybe_advance_sector();
        if self.cur_sector >= self.total_sectors {
            return Ok(false);
        }

        // Fallback timeout retransmit if tail chunk or ACK was lost.
        if self.pending_mask == 0 {
            if now_ms.wrapping_sub(self.last_tx_ms) < self.retry_timeout_ms {
                return Ok(false);
            }
            let entry = self.entries[usize::from(self.cur_sector)];
            let full = sector_mask_for_op(entry.op, self.chunk_count);
            let mut missing = 0_u16;
            if self.peer_count < self.expected_peers {
                missing = full;
            } else {
                for p in &self.peers[..self.peer_count] {
                    if !p.cur_sector_done {
                        missing |= full & !p.cur_sector_rx_mask;
                    }
                }
            }
            if missing == 0 {
                return Ok(false);
            }
            self.pending_mask = missing;
            self.stats.timeout_retransmits = self.stats.timeout_retransmits.wrapping_add(1);
        }

        let chunk_idx = self.pending_mask.trailing_zeros() as u8;
        self.pending_mask &= !self.pending_mask.isolate_lowest_one();

        let tx_seq = self.alloc_tx_seq();
        self.chunk_last_tx_seq[usize::from(chunk_idx)] = tx_seq;
        self.last_tx_ms = now_ms;

        // One-shot simulated drop (never triggers on retry).
        if self.drop_once == Some((self.cur_sector, chunk_idx)) {
            self.drop_once = None;
            self.stats.injected_drops = self.stats.injected_drops.wrapping_add(1);
            return Ok(false);
        }

        let tamper_now = if self.tamper_once == Some((self.cur_sector, chunk_idx)) {
            self.tamper_once = None;
            self.stats.injected_tampers = self.stats.injected_tampers.wrapping_add(1);
            true
        } else {
            false
        };

        let sec_idx = usize::from(self.cur_sector);
        let entry = self.entries[sec_idx];
        let (chunk_offset, chunk_len, chunk_count, payload): (u16, u16, u8, &[u8]) = match entry.op
        {
            SectorOp::CopyBase | SectorOp::EraseFF => (0, 0, 1, &[]),
            SectorOp::WriteData => {
                let off = usize::from(chunk_idx) * self.max_chunk_bytes;
                let rem = OTA_SECTOR_BYTES.saturating_sub(off);
                let len = if rem < self.max_chunk_bytes {
                    rem
                } else {
                    self.max_chunk_bytes
                };
                let sec_bytes = target_sectors
                    .get(sec_idx)
                    .ok_or(PublishError::Link(orion_device_core::SendError::TooLarge))?;
                (
                    off as u16,
                    len as u16,
                    self.chunk_count,
                    &sec_bytes[off..off + len],
                )
            }
        };

        let frame = OtaDeltaChunkFrame {
            header: OtaDeltaChunkHeader {
                op: entry.op,
                session_id: self.session_id,
                target_crc32c: self.target_crc32c,
                sector_crc32c: entry.sector_crc32c,
                total_sectors: self.total_sectors,
                sector_idx: self.cur_sector,
                src_sector: entry.src_sector,
                chunk_offset,
                chunk_len,
                chunk_idx,
                chunk_count,
                tx_seq,
                timestamp_us,
            },
            payload,
        };
        let wire_len = ota_chunk_wire_len(payload.len());
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            wire_len,
            |dst| {
                let ok = frame.encode(dst).ok().filter(|&n| n == wire_len).is_some();
                if ok && tamper_now {
                    // Flip 1 bit in the encoded wire frame so receiver rejects BadChunkCrc.
                    let pos = if wire_len > 44 { 44 } else { 12 };
                    dst[pos] ^= 0x80;
                }
                ok.then_some(())
            },
        )?;
        self.stats.chunks_sent = self.stats.chunks_sent.wrapping_add(1);
        Ok(true)
    }

    fn alloc_tx_seq(&mut self) -> u32 {
        let seq = self.next_tx_seq;
        let next = seq.wrapping_add(1);
        self.next_tx_seq = if next == 0 { 1 } else { next };
        seq
    }

    fn find_or_insert_peer(&mut self, node_id: u32) -> Option<usize> {
        for (i, p) in self.peers[..self.peer_count].iter().enumerate() {
            if p.node_id == node_id {
                return Some(i);
            }
        }
        if self.peer_count >= MAX_PEERS {
            return None;
        }
        let idx = self.peer_count;
        self.peers[idx] = PeerState {
            node_id,
            cur_sector_rx_mask: 0,
            cur_sector_done: false,
            sectors_done: 0,
            committed: false,
            rejected: false,
            last_detail: 0,
        };
        self.peer_count += 1;
        Some(idx)
    }

    fn queue_dropped_chunks_before(&mut self, missing_mask: u16, ack_tx_seq: u32) {
        if missing_mask == 0 {
            return;
        }
        let mut idx = 0_usize;
        while idx < OTA_SECTOR_MAX_CHUNKS {
            let bit = 1_u16 << idx;
            let sent_seq = self.chunk_last_tx_seq[idx];
            if (missing_mask & bit) != 0
                && sent_seq != 0
                && sent_seq < ack_tx_seq
                && (self.pending_mask & bit) == 0
            {
                self.pending_mask |= bit;
                self.stats.retransmits = self.stats.retransmits.wrapping_add(1);
            }
            idx += 1;
        }
    }

    fn queue_nacked_chunks(&mut self, missing_mask: u16, ack_tx_seq: u32) {
        if missing_mask == 0 {
            return;
        }
        let mut idx = 0_usize;
        while idx < OTA_SECTOR_MAX_CHUNKS {
            let bit = 1_u16 << idx;
            let sent_seq = self.chunk_last_tx_seq[idx];
            if (missing_mask & bit) != 0
                && sent_seq != 0
                && (ack_tx_seq == 0 || sent_seq <= ack_tx_seq)
                && (self.pending_mask & bit) == 0
            {
                self.pending_mask |= bit;
                self.stats.retransmits = self.stats.retransmits.wrapping_add(1);
            }
            idx += 1;
        }
    }

    fn maybe_advance_sector(&mut self) {
        if self.cur_sector >= self.total_sectors || self.peer_count < self.expected_peers {
            return;
        }
        if !self.peers[..self.peer_count]
            .iter()
            .all(|p| p.cur_sector_done || p.committed || p.rejected)
        {
            return;
        }
        self.cur_sector += 1;
        self.chunk_last_tx_seq = [0_u32; OTA_SECTOR_MAX_CHUNKS];
        if self.cur_sector < self.total_sectors {
            for p in &mut self.peers[..self.peer_count] {
                if !p.committed && !p.rejected {
                    p.cur_sector_done = false;
                    p.cur_sector_rx_mask = 0;
                }
            }
            let next_op = self.entries[usize::from(self.cur_sector)].op;
            self.pending_mask = sector_mask_for_op(next_op, self.chunk_count);
        } else {
            self.pending_mask = 0;
        }
    }
}

#[inline]
const fn sector_mask_for_op(op: SectorOp, chunk_count: u8) -> u16 {
    match op {
        SectorOp::CopyBase | SectorOp::EraseFF => 1,
        SectorOp::WriteData => ota_full_chunk_mask(chunk_count),
    }
}

/// Cumulative counters kept by [`SectorOtaSubscriber`]. All counters wrap on overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SectorOtaSubStats {
    /// Total `"OA"` v1 ACKs transmitted onto a [`Link`].
    pub acks_sent: u32,
    /// Oldest non-terminal ACK overwritten because the 16-slot ring filled.
    pub ack_ring_overwrites: u32,
    /// ACK transmits deferred cleanly because `link.is_free()` was `false`.
    pub busy_skips: u32,
}

/// Zero-alloc `#![no_std]` sector-delta OTA subscriber wrapping [`OtaDeltaReceiver`] with a
/// 16-slot selective-ACK ring buffer.
#[derive(Clone, Debug)]
pub struct SectorOtaSubscriber<const MAX_SECTORS: usize> {
    receiver: OtaDeltaReceiver<MAX_SECTORS>,
    ack_ring: [Option<OtaDeltaAck>; ACK_RING_CAP],
    ring_head: usize,
    ring_len: usize,
    sub_stats: SectorOtaSubStats,
}

impl<const MAX_SECTORS: usize> SectorOtaSubscriber<MAX_SECTORS> {
    /// Creates a subscriber for `node_id` (`!= 0`).
    #[must_use]
    pub const fn new(node_id: u32) -> Self {
        Self {
            receiver: OtaDeltaReceiver::new(node_id),
            ack_ring: [None; ACK_RING_CAP],
            ring_head: 0,
            ring_len: 0,
            sub_stats: SectorOtaSubStats {
                acks_sent: 0,
                ack_ring_overwrites: 0,
                busy_skips: 0,
            },
        }
    }

    /// Underlying receiver statistics.
    #[must_use]
    pub const fn rx_stats(&self) -> OtaDeltaRxStats {
        self.receiver.stats()
    }

    /// Subscriber ACK-ring statistics.
    #[must_use]
    pub const fn sub_stats(&self) -> SectorOtaSubStats {
        self.sub_stats
    }

    /// Last committed `(session_id, total_sectors, target_crc32c)`, if any.
    #[must_use]
    pub const fn committed_session(&self) -> Option<(u32, u16, u32)> {
        self.receiver.committed_session()
    }

    /// Number of ACKs currently queued for transmission.
    #[must_use]
    pub const fn queued_acks(&self) -> usize {
        self.ring_len
    }

    /// Ingests one raw `"OD"` v1 chunk payload against `backend`, queuing any resulting `"OA"` v1
    /// selective ACK, `SectorComplete`, `NackChunk`, `Committed`, or `Rejected` reply.
    ///
    /// # Errors
    ///
    /// [`OtaDeltaError`].
    pub fn ingest(
        &mut self,
        payload: &[u8],
        backend: &mut impl SectorFlashBackend,
    ) -> Result<OtaDeltaEvent, OtaDeltaError> {
        let res = self.receiver.push_bytes(payload, backend);
        if let Some(ack) = self.receiver.take_pending_ack() {
            self.enqueue_ack(ack);
        }
        res
    }

    /// Emits the next queued 32-byte `"OA"` v1 ACK when open, subscribed, and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_ack_wanted<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_ack_inner(topics, link, target, host_time_ns, true)
    }

    /// Emits the next queued 32-byte `"OA"` v1 ACK when open and free.
    ///
    /// # Errors
    ///
    /// [`PublishError`].
    pub fn poll_ack<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        target: (usize, u16),
        host_time_ns: u64,
    ) -> Result<bool, PublishError> {
        self.poll_ack_inner(topics, link, target, host_time_ns, false)
    }

    fn poll_ack_inner<const N: usize, const TX: usize>(
        &mut self,
        topics: &mut Topics<N>,
        link: &mut Link<TX>,
        (topic, field): (usize, u16),
        host_time_ns: u64,
        require_subscriber: bool,
    ) -> Result<bool, PublishError> {
        if self.ring_len == 0 {
            return Ok(false);
        }
        match topics.state(topic) {
            None => return Err(PublishError::NoSuchTopic),
            Some(TopicState::Refused { .. }) => return Err(PublishError::NotOpen),
            Some(TopicState::Declaring(_)) => return Ok(false),
            Some(TopicState::Open { subscribers, .. }) => {
                if require_subscriber && subscribers == 0 {
                    return Ok(false);
                }
            }
        }
        if !link.is_free() {
            self.sub_stats.busy_skips = self.sub_stats.busy_skips.wrapping_add(1);
            return Ok(false);
        }

        let Some(ack) = self.ack_ring[self.ring_head] else {
            return Ok(false);
        };
        topics.publish_bytes_flagged_with(
            link,
            topic,
            field,
            (host_time_ns, SampleFlags::NONE),
            OTA_ACK_LEN,
            |dst| {
                ack.encode(dst)
                    .ok()
                    .filter(|&n| n == OTA_ACK_LEN)
                    .map(|_| ())
            },
        )?;
        self.ack_ring[self.ring_head] = None;
        self.ring_head = (self.ring_head + 1) & (ACK_RING_CAP - 1);
        self.ring_len -= 1;
        self.sub_stats.acks_sent = self.sub_stats.acks_sent.wrapping_add(1);
        Ok(true)
    }

    fn enqueue_ack(&mut self, ack: OtaDeltaAck) {
        if self.ring_len == ACK_RING_CAP {
            self.ring_head = (self.ring_head + 1) & (ACK_RING_CAP - 1);
            self.ring_len -= 1;
            self.sub_stats.ack_ring_overwrites = self.sub_stats.ack_ring_overwrites.wrapping_add(1);
        }
        let tail = (self.ring_head + self.ring_len) & (ACK_RING_CAP - 1);
        self.ack_ring[tail] = Some(ack);
        self.ring_len += 1;
    }
}
