//! A run's finish: how it ended, sent to node logic, and how large an output it may carry, a
//! frame's worth less what goes around it.

use orion_connect::ClientError;
use orion_msg_actions::{ActionResult, Outcome};
use orion_types::ActionName;
use orion_wire::Bytes;

use crate::Registration;

impl Registration {
    /// Says how a run ended. Every run handed to this program must be finished, whatever
    /// became of it.
    ///
    /// # Errors
    ///
    /// If the connection broke, or [`ClientError::OutputTooLarge`]: `output` does not fit a
    /// frame ([`Registration::max_output`]), and the run was finished as failed in its place,
    /// saying so to its caller. The session goes on either way.
    pub fn finish(
        &mut self,
        call: u64,
        outcome: Outcome,
        output: &[u8],
        detail: &str,
    ) -> Result<(), ClientError> {
        self.finish_with_code(call, outcome, 0, output, detail)
    }

    /// Says how a run ended, with the action's own status `code` for the caller to branch on
    /// (zero for none). What a code means is the action's to define and document; the words
    /// for people still go in `detail`.
    ///
    /// # Errors
    ///
    /// As [`Registration::finish`].
    pub fn finish_with_code(
        &mut self,
        call: u64,
        outcome: Outcome,
        code: u32,
        output: &[u8],
        detail: &str,
    ) -> Result<(), ClientError> {
        let answer = |outcome, output, detail| ActionResult {
            call,
            outcome,
            output: Bytes(output),
            detail,
            code,
            instance: 0,
            run: 0,
            action: "",
        };
        let too_large = self.too_large(call, code, output, detail);
        // One answer too large fails its run, in words, and nothing else: the caller hears why
        // instead of waiting, and the session and its other runs go on.
        let seq = match &too_large {
            None => self.client.send(&answer(outcome, output, detail))?,
            Some(error) => {
                let words = error.to_string();
                self.client.send(&answer(Outcome::Failed, &[], &words))?
            }
        };
        let mut state = self.state.borrow_mut();
        state.claimed.retain(|(claimed, _)| *claimed != call);
        state.finished.retain(|(finished, _)| *finished != call);
        state.finished.push((call, seq));
        too_large.map_or(Ok(()), Err)
    }

    /// Why node logic refused how run `call` ended, if it did and it has arrived: a kept run
    /// that had already ended (its program not back in time) is refused, naming how it
    /// ended. Read once.
    ///
    /// # Errors
    ///
    /// If the connection broke.
    pub fn refused(&mut self, call: u64) -> Result<Option<ClientError>, ClientError> {
        self.client.drain()?;
        let seq = self
            .state
            .borrow()
            .finished
            .iter()
            .find(|(finished, _)| *finished == call)
            .map(|(_, seq)| *seq);
        Ok(seq.and_then(|seq| self.client.refusal(seq)))
    }

    /// The most bytes of output a run's finish carries with `detail` as its words, whatever
    /// the run, its code and its action's name: what is left of the session's largest frame
    /// ([`orion_connect::Session::frame_limit`]) after the rest of the answer and what node
    /// logic adds to it on the way to the caller, so it reaches a caller whose frames are as
    /// large. A finish within it always fits; one a little over may still. Asked of this
    /// session as it is: a reconnect may change it.
    #[must_use]
    pub fn max_output(&self, detail: &str) -> usize {
        self.room(u64::MAX, u32::MAX, &"a".repeat(ActionName::MAX), detail)
    }

    /// The most bytes of output that fit an answer to `call` of `action`, with `code` and
    /// `detail`, all the way to a caller whose frames are as large as this session's.
    fn room(&self, call: u64, code: u32, action: &str, detail: &str) -> usize {
        let limit = self.client.session(|session| session.frame_limit());
        // As node logic passes it on: with the run's handle and its action's name, inside the
        // answer it gives the comm core.
        let body = limit.saturating_sub(orion_wire::frame::FRAME_OVERHEAD + PASSED_ON);
        let answer = ActionResult {
            call,
            outcome: Outcome::Succeeded,
            output: Bytes(&[]),
            detail,
            code,
            instance: u64::MAX,
            run: u64::MAX,
            action,
        };
        answer.output_room(body, &mut vec![0_u8; body])
    }

    /// Why `output` cannot be the answer to `call`, if it cannot: measured only when it may
    /// not fit, since most answers are far below.
    pub(crate) fn too_large(
        &self,
        call: u64,
        code: u32,
        output: &[u8],
        detail: &str,
    ) -> Option<ClientError> {
        let near = output.len() + detail.len() + ActionName::MAX + 64;
        let limit = self.client.session(|session| session.frame_limit());
        if near <= limit.saturating_sub(orion_wire::frame::FRAME_OVERHEAD + PASSED_ON) {
            return None;
        }
        let action = self.action_of(call);
        let room = self.room(call, code, &action, detail);
        (output.len() > room).then_some(ClientError::OutputTooLarge {
            action,
            size: output.len(),
            limit: room,
        })
    }

    /// The action run `call` is of, as this program was told it.
    fn action_of(&self, call: u64) -> String {
        self.state
            .borrow()
            .claimed
            .iter()
            .find(|(claimed, _)| *claimed == call)
            .map_or_else(String::new, |(_, name)| name.clone())
    }
}

/// What is put around an answer on its way to the caller, at most: the comm core passing it
/// to node logic (the session, seq, kind, class, uid, the caller as a key in hex, the
/// payload's length), more than node logic passing it back (the session, kind, whether it may
/// be dropped, the payload's length).
const PASSED_ON: usize = 5 + 3 + 1 + 1 + 5 + 1 + 64 + 3;
