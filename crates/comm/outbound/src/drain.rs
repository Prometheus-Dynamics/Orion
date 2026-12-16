//! Taking samples off a topic's ring and sending them to the sessions that subscribe.

use orion_broker::TopicId;
use orion_msg_topics::{Sample, SampleFlags};
use orion_server::{Delivery, Error, SessionId, Sessions};
use orion_wire::{frame, kind};
use shm_ring::{Flags, Next};

use super::{Counters, OutboundLimits, TopicFeed, bit};

/// Drains up to `limits.turn` samples from `feed`'s single shared SHM reader and fans each out
/// to all live subscribers on that topic with one prefix encode, one body CRC-32C for multi-sub
/// fan-out, and zero scratch-buffer copies.
pub(super) fn drain_feed(
    feed: &mut TopicFeed,
    sessions: &mut Sessions,
    limits: OutboundLimits,
    counters: &mut Counters,
    sweep_full: bool,
) -> bool {
    if !sweep_full && feed.reader.pending() == 0 {
        return false;
    }
    let mut ready_subs = 0_usize;
    for sub in &mut feed.subscribers {
        let sp = sessions.pending(sub.session);
        sub.start_pending = sp;
        if let Some(at) = sub.blocked_at {
            if sp < at {
                sub.blocked_at = None;
                ready_subs += 1;
            }
        } else {
            ready_subs += 1;
        }
    }
    if ready_subs == 0 && !sweep_full {
        return false;
    }
    let yield_mark = limits.max_bytes.saturating_sub(limits.max_bytes / 4);
    let mut yield_needed = false;
    let mut steps = 0_usize;
    let mut prefix = [0_u8; 32];
    while steps < limits.turn {
        // If any healthy subscriber started below the 75% watermark and crossed it this turn,
        // yield so `Comm::write` on this `LocalSet` can flush to sockets before risking a drop.
        if yield_needed {
            return true;
        }
        let sample = match feed.reader.next() {
            Next::Empty => break,
            Next::Skipped(lost) => {
                // The ring went round before these were looked at. Whatever of them
                // others depended on is lost with them.
                for sub in &mut feed.subscribers {
                    counters.overrun += lost;
                    sub.skipping = sub.keyed;
                }
                steps += 1;
                continue;
            }
            Next::Sample(sample) => sample,
        };
        steps += 1;
        let field = bit(sample.field.0);
        let key = sample.flags.has(Flags::OTHERS_DEPEND);
        let needed = sample.payload.len() + 32;
        let prefix_len = Sample::encode_prefix(
            feed.topic.0,
            sample.field.0,
            sample.time,
            SampleFlags(sample.flags.0),
            sample.payload.len(),
            &mut prefix,
        )
        .ok();
        // When fanning out to multiple unblocked subscribers, compute the payload CRC-32C lazily
        // at most once and derive each subscriber's per-seq frame CRC in O(log N) shifts.
        let use_body_crc = ready_subs > 1 && sample.payload.len() >= 128;
        let mut body_crc: Option<frame::BodyCrc> = None;
        let mut still_ready = 0_usize;
        for sub in &mut feed.subscribers {
            if key {
                sub.keyed |= field;
            }
            if sub.blocked_at.is_some() {
                counters.dropped += 1;
                sub.skipping |= sub.keyed & field;
                continue;
            }
            if sub.skipping & field != 0 && !key {
                // It depends on one this subscriber never got.
                counters.dropped += 1;
                still_ready += 1;
                continue;
            }
            let now_pending = sessions.pending(sub.session);
            let room = now_pending + needed <= limits.max_bytes;
            let sent = room
                && prefix_len.is_some_and(|n| {
                    let pre = &prefix[..n];
                    if use_body_crc {
                        let crc = *body_crc
                            .get_or_insert_with(|| frame::body_crc_parts(pre, sample.payload));
                        sessions.send_frame_parts_with_body_crc(
                            sub.session,
                            kind::TOPIC_SAMPLE,
                            pre,
                            sample.payload,
                            crc,
                            [],
                            Delivery::MayDrop,
                        ) == Ok(())
                    } else {
                        sessions.send_frame_parts(
                            sub.session,
                            kind::TOPIC_SAMPLE,
                            pre,
                            sample.payload,
                            [],
                            Delivery::MayDrop,
                        ) == Ok(())
                    }
                });
            if sent {
                counters.sent += 1;
                sub.skipping &= !field;
                sub.blocked_at = None;
                still_ready += 1;
                if sub.start_pending < yield_mark {
                    let after_pending = now_pending
                        + prefix_len.unwrap_or(0)
                        + sample.payload.len()
                        + frame::FRAME_OVERHEAD;
                    if after_pending >= yield_mark {
                        yield_needed = true;
                    }
                }
            } else {
                counters.dropped += 1;
                // What depends on it is of no use now: on to the next independent one.
                sub.skipping |= sub.keyed & field;
                if now_pending > 0 {
                    sub.blocked_at = Some(now_pending);
                    sessions.watch_drain(sub.session);
                } else {
                    still_ready += 1;
                }
            }
        }
        ready_subs = still_ready;
        if ready_subs == 0 && !sweep_full {
            break;
        }
    }
    steps >= limits.turn && ready_subs > 0
}

pub(super) fn send(
    sessions: &mut Sessions,
    session: SessionId,
    topic: TopicId,
    sample: &shm_ring::Sample<'_>,
    marks: u8,
) -> Result<(), Error> {
    let mut prefix = [0_u8; 32];
    let n = Sample::encode_prefix(
        topic.0,
        sample.field.0,
        sample.time,
        SampleFlags(sample.flags.0 | marks),
        sample.payload.len(),
        &mut prefix,
    )?;
    // A sample is one of a stream: a subscriber is never closed for not taking one.
    sessions.send_frame_parts(
        session,
        kind::TOPIC_SAMPLE,
        &prefix[..n],
        sample.payload,
        [],
        Delivery::MayDrop,
    )
}
