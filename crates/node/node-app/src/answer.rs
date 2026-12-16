//! Node logic's answers, sent to the comm core inside a [`NodeAnswer`] for it to pass on.
//!
//! One answer too large for node logic's own frames ends nothing: an action's result is passed
//! on as its run failed, saying how large its output was and how much fits
//! ([`orion_msg_actions::fit_result`]), so its caller is not left waiting; any other is dropped
//! with a warning. Node logic's session goes on either way.

use orion_connect::{Client, ClientError, Cx};
use orion_msg_session::NodeAnswer;
use orion_reply::Out;
use orion_wire::{Bytes, kind};
use tracing::warn;

/// Sends one answer with `send`, whose frames are at most `limit` bytes.
fn pass(
    send: &mut impl FnMut(&[u8], &[u8]) -> Result<u16, ClientError>,
    limit: usize,
    (session, kind, payload, may_drop): (u32, u8, &[u8], bool),
) -> Result<(), ClientError> {
    let mut prefix = [0_u8; 24];
    let n = NodeAnswer::encode_prefix(session, kind, may_drop, payload.len(), &mut prefix)
        .map_err(|_| ClientError::Protocol("a node answer prefix over 24 bytes"))?;
    match send(&prefix[..n], payload) {
        Err(ClientError::TooLarge { .. }) => {}
        other => return other.map(drop),
    }
    if kind == kind::ACTION_RESULT {
        let mut out = vec![0_u8; limit];
        // What the answer around it takes, its payload's length the most it can be.
        let around = orion_wire::encode_body(
            &NodeAnswer {
                session,
                kind,
                may_drop,
                payload: Bytes(&[]),
            },
            0,
            &mut out,
        )
        .map_or(limit, |len| len + 4);
        let body = limit.saturating_sub(around);
        if let Some(len) = orion_msg_actions::fit_result(payload, body, &mut out) {
            let n = NodeAnswer::encode_prefix(session, kind, may_drop, len, &mut prefix)
                .map_err(|_| ClientError::Protocol("a node answer prefix over 24 bytes"))?;
            return send(&prefix[..n], &out[..len]).map(drop);
        }
    }
    warn!(
        session,
        kind,
        bytes = payload.len(),
        limit,
        "an answer too large for a frame was dropped"
    );
    Ok(())
}

/// Answers while a frame from the comm core is held.
pub(crate) struct Through<'a, 'b> {
    pub(crate) cx: &'a mut Cx<'b>,
    pub(crate) scratch: &'a mut Vec<u8>,
    pub(crate) failed: Option<ClientError>,
}

impl Out for Through<'_, '_> {
    fn frame(&mut self, session: u32, kind: u8, payload: &[u8], may_drop: bool) {
        if self.failed.is_some() {
            return;
        }
        let limit = self.cx.frame_limit();
        let cx = &mut *self.cx;
        if let Err(error) = pass(
            &mut |prefix, tail| cx.send_frame_parts(kind::NODE_ANSWER, prefix, tail, &[]),
            limit,
            (session, kind, payload, may_drop),
        ) {
            self.failed = Some(error);
        }
    }

    fn scratch(&mut self) -> &mut Vec<u8> {
        self.scratch
    }
}

/// Sends between frames: what a deadline has node logic say.
pub(crate) struct Direct<'a> {
    client: &'a Client,
    scratch: &'a mut Vec<u8>,
    failed: Option<ClientError>,
}

impl<'a> Direct<'a> {
    pub(crate) const fn new(client: &'a Client, scratch: &'a mut Vec<u8>) -> Self {
        Self {
            client,
            scratch,
            failed: None,
        }
    }

    pub(crate) fn result(self) -> Result<(), ClientError> {
        self.failed.map_or(Ok(()), Err)
    }
}

impl Out for Direct<'_> {
    fn frame(&mut self, session: u32, kind: u8, payload: &[u8], may_drop: bool) {
        if self.failed.is_some() {
            return;
        }
        let limit = self.client.session(|session| session.frame_limit());
        let client = self.client;
        if let Err(error) = pass(
            &mut |prefix, tail| client.send_frame_parts(kind::NODE_ANSWER, prefix, tail, &[]),
            limit,
            (session, kind, payload, may_drop),
        ) {
            self.failed = Some(error);
        }
    }

    fn scratch(&mut self) -> &mut Vec<u8> {
        self.scratch
    }
}

#[cfg(test)]
mod tests {
    use orion_msg_actions::{ActionResult, Outcome};
    use orion_wire::{Decode, frame};

    use super::*;

    /// Sends into frames of `limit` bytes, keeping each answer that fit as (kind, payload).
    fn sender(
        limit: usize,
        sent: &mut Vec<(u8, Vec<u8>)>,
    ) -> impl FnMut(&[u8], &[u8]) -> Result<u16, ClientError> + '_ {
        move |prefix, tail| {
            let size = prefix.len() + tail.len() + frame::FRAME_OVERHEAD;
            if size > limit {
                return Err(ClientError::TooLarge { size, limit });
            }
            let mut body = Vec::with_capacity(prefix.len() + tail.len());
            body.extend_from_slice(prefix);
            body.extend_from_slice(tail);
            let answer = NodeAnswer::decode(&body).expect("valid NodeAnswer");
            sent.push((answer.kind, answer.payload.0.to_vec()));
            Ok(1)
        }
    }

    fn result(output: &[u8]) -> Vec<u8> {
        let mut out = vec![0; 2 * output.len() + 256];
        let len = orion_wire::body::encode_fields(
            &ActionResult {
                call: 9,
                outcome: Outcome::Succeeded,
                output: Bytes(output),
                detail: "",
                code: 0,
                instance: 3,
                run: 4,
                action: "catalog",
            },
            &mut out,
        )
        .expect("encode");
        out.truncate(len);
        out
    }

    #[test]
    fn a_result_too_large_for_node_logic_s_frames_fails_its_run_and_nothing_ends() {
        let mut sent = Vec::new();
        let big = result(&[7; 2000]);
        let passed = pass(
            &mut sender(1024, &mut sent),
            1024,
            (5, kind::ACTION_RESULT, &big, false),
        );
        assert!(passed.is_ok(), "{passed:?}");
        let [(kind, payload)] = sent.as_slice() else {
            panic!("{sent:?}");
        };
        assert_eq!(*kind, kind::ACTION_RESULT);
        let failed = ActionResult::decode(payload).expect("a result");
        assert_eq!((failed.call, failed.outcome), (9, Outcome::Failed));
        assert!(
            failed
                .detail
                .starts_with("output of `catalog` is 2000 bytes, over the "),
            "{}",
            failed.detail
        );

        // Anything else too large is dropped, and node logic's session goes on.
        let mut sent = Vec::new();
        let passed = pass(
            &mut sender(1024, &mut sent),
            1024,
            (5, kind::CHANGED, &[1; 2000], false),
        );
        assert!(passed.is_ok() && sent.is_empty(), "{passed:?} {sent:?}");

        // What fits goes as it is.
        let small = result(b"two pipelines");
        let mut sent = Vec::new();
        pass(
            &mut sender(1024, &mut sent),
            1024,
            (5, kind::ACTION_RESULT, &small, false),
        )
        .expect("sent");
        assert_eq!(sent, [(kind::ACTION_RESULT, small)]);
    }
}
