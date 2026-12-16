//! A refusal from node logic, told as the session it is for hears it; a result too large for
//! the session it is for, told as its run failed.

use orion_msg_actions::{ActionResult, Claim, Outcome};
use orion_msg_session::{NodeAnswer, Refusal};
use orion_server::{Delivery, Error, SessionId, Sessions};
use orion_wire::body::encode_fields;
use orion_wire::{Bytes, Decode, kind};

use crate::{Passed, Relay};

impl Relay {
    /// A request from `from` too large for node logic's frames: its own fault, not node
    /// logic's, which goes on. A result is passed on as its run failed ([`shrunk`]); the sender
    /// is refused, saying why.
    pub(crate) fn pass_too_large(
        &mut self,
        sessions: &mut Sessions,
        node: SessionId,
        (from, seq, kind): (SessionId, u16, u8),
        payload: &[u8],
        delivery: Delivery,
    ) -> Passed {
        let max = sessions.get(node).map_or(0, |info| info.max_frame as usize);
        let (fitted, words) = shrunk(payload, kind, max);
        let passed = fitted.map_or(Passed::TooLarge, |fitted| {
            self.pass(sessions, node, from, seq, kind, &fitted, delivery)
        });
        let refusal = Refusal {
            request_seq: seq,
            code: Error::BufferTooSmall.code(),
            detail: &words,
        };
        let _ = sessions.send(from, &refusal, Delivery::Must);
        passed
    }
}

impl Relay {
    /// Node logic handed `to` a run too large for its frames: the run cannot reach the program
    /// that would run it. It ends as that program's failure, in words, as if it had answered
    /// so, and its caller is told at once rather than waiting for an answer that cannot come.
    /// Node logic and both sessions go on.
    pub(crate) fn claim_too_large(
        &mut self,
        sessions: &mut Sessions,
        node: SessionId,
        to: SessionId,
        claim: &[u8],
    ) {
        let Ok(run) = Claim::decode(claim) else {
            return;
        };
        let max = sessions.get(to).map_or(0, |info| info.max_frame as usize);
        let words = format!(
            "arguments of {} bytes, over the provider's {}-byte limit",
            run.args.0.len(),
            args_room(&run, max)
        );
        let failed = ActionResult {
            call: run.call,
            outcome: Outcome::Failed,
            output: Bytes(&[]),
            detail: &words,
            code: 0,
            instance: 0,
            run: 0,
            action: "",
        };
        let mut out = vec![0_u8; words.len() + 64];
        if let Ok(len) = encode_fields(&failed, &mut out) {
            let _ = self.pass(
                sessions,
                node,
                to,
                0,
                kind::ACTION_RESULT,
                &out[..len],
                Delivery::Must,
            );
        }
    }
}

/// The most bytes of arguments `run` could have carried in a frame of `max` bytes, the rest of
/// it as it is.
fn args_room(run: &Claim<'_>, max: usize) -> usize {
    let empty = Claim {
        args: Bytes(&[]),
        ..run.clone()
    };
    let mut buf = vec![0_u8; max];
    // With no arguments their length takes one byte; with `n`, as many as `n` needs.
    let Ok(rest) = encode_fields(&empty, &mut buf) else {
        return 0;
    };
    let around = orion_wire::frame::FRAME_OVERHEAD + rest - 1;
    (1..=5)
        .filter_map(|len_bytes| {
            let n = max.checked_sub(around + len_bytes)?;
            (varint_len(n) == len_bytes).then_some(n)
        })
        .max()
        .unwrap_or(0)
}

/// The bytes a length takes on the wire.
const fn varint_len(n: usize) -> usize {
    let mut len = 1;
    let mut rest = n >> 7;
    while rest > 0 {
        len += 1;
        rest >>= 7;
    }
    len
}

/// What a request too large for node logic's frames (`node_max` bytes) is passed on as, and
/// the words its sender is refused with. An action's result goes on as its run failed, saying
/// how large its output was and how much fits ([`orion_msg_actions::fit_result`]), so its
/// caller is told; anything else is not passed at all. Node logic goes on either way.
pub(crate) fn shrunk(payload: &[u8], kind: u8, node_max: usize) -> (Option<Vec<u8>>, String) {
    // What a `NodeRequest` puts around a payload, at most: the session, seq, kind, class, uid,
    // the caller (a key in hex at most) and the payload's length.
    const AROUND: usize = 5 + 3 + 1 + 1 + 5 + 1 + 64 + 3;
    let body = node_max.saturating_sub(orion_wire::frame::FRAME_OVERHEAD + AROUND);
    if kind == kind::ACTION_RESULT {
        let mut out = vec![0; body];
        if let Some(len) = orion_msg_actions::fit_result(payload, body, &mut out) {
            out.truncate(len);
            let words = orion_msg_actions::ActionResult::decode(&out)
                .map(|failed| failed.detail.to_owned())
                .unwrap_or_default();
            return (Some(out), words);
        }
    }
    let words = format!(
        "a request of {} bytes is over the {body}-byte limit of what node logic is passed",
        payload.len()
    );
    (None, words)
}

/// Node logic's `answer` did not fit `to`'s frames. A result is told as its run failed, saying
/// so, rather than the caller waiting for an answer that cannot come
/// ([`orion_msg_actions::fit_result`]); anything else was dropped, as before.
pub(crate) fn too_large(
    sessions: &mut Sessions,
    to: SessionId,
    answer: &NodeAnswer<'_>,
    delivery: Delivery,
) {
    if answer.kind != kind::ACTION_RESULT {
        return;
    }
    let max = sessions.get(to).map_or(0, |info| info.max_frame as usize);
    let mut out = vec![0; max.saturating_sub(orion_wire::frame::FRAME_OVERHEAD)];
    if let Some(len) = orion_msg_actions::fit_result(answer.payload.0, out.len(), &mut out) {
        let _ = sessions.send_frame(to, answer.kind, &out[..len], [], delivery);
    }
}

/// Node logic's refusal as a session at `level` is to be told it, if that is not as it came.
pub(crate) fn told<'a>(answer: &NodeAnswer<'a>, level: u16) -> Option<Refusal<'a>> {
    if answer.kind != kind::REFUSAL {
        return None;
    }
    let refusal = Refusal::decode(answer.payload.0).ok()?;
    let error = refusal.error()?;
    let told = orion_server::spoken(error, level);
    (told != error).then(|| Refusal {
        request_seq: refusal.request_seq,
        code: told.code(),
        detail: told.as_str(),
    })
}

#[cfg(test)]
mod tests {
    use orion_wire::body::encode_fields;

    use orion_server::Error;
    use orion_wire::Bytes;

    use super::*;

    fn refusal(error: Error, buf: &mut [u8]) -> usize {
        let refusal = Refusal {
            request_seq: 7,
            code: error.code(),
            detail: error.as_str(),
        };
        encode_fields(&refusal, buf).expect("encode")
    }

    #[test]
    fn a_refusal_from_node_logic_is_told_as_the_sessions_level_hears_it() {
        let mut buf = [0_u8; 128];
        let len = refusal(Error::Restoring, &mut buf);
        let answer = |kind| NodeAnswer {
            session: 1,
            kind,
            may_drop: false,
            payload: Bytes(&buf[..len]),
        };
        // Below the level: not found, under the same request.
        let older = told(&answer(kind::REFUSAL), orion_server::RESTORING_LEVEL - 1).expect("told");
        assert_eq!(
            (older.request_seq, older.error(), older.detail),
            (7, Some(Error::NotFound), Error::NotFound.as_str())
        );
        // At the level, and for anything that is not a refusal: as it came.
        assert!(told(&answer(kind::REFUSAL), orion_server::RESTORING_LEVEL).is_none());
        assert!(told(&answer(kind::PONG), 0).is_none());
        let len = refusal(Error::Busy, &mut buf);
        let busy = NodeAnswer {
            session: 1,
            kind: kind::REFUSAL,
            may_drop: false,
            payload: Bytes(&buf[..len]),
        };
        assert!(told(&busy, 0).is_none());
    }
}
