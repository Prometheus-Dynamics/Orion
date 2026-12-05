//! A result whose output does not fit the frame it must travel in: its run fails, saying so,
//! in place of an answer that would be dropped and leave the caller waiting.

use core::fmt;

use orion_wire::Bytes;
use orion_wire::body::encode_fields;

use crate::{ActionResult, Outcome};

/// Why a run was failed in place of its answer: `output of <action> is <size> bytes, over the
/// <limit>-byte limit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TooLarge<'a> {
    /// The action; empty when not known.
    pub action: &'a str,
    /// The bytes of output the run gave.
    pub size: usize,
    /// The most bytes of output that fit.
    pub limit: usize,
}

impl fmt::Display for TooLarge<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let action = if self.action.is_empty() {
            "the action"
        } else {
            self.action
        };
        write!(
            f,
            "output of `{action}` is {} bytes, over the {}-byte limit",
            self.size, self.limit
        )
    }
}

impl ActionResult<'_> {
    /// The most bytes of output that fit a body of `body` bytes with this result's other fields
    /// as they are. `scratch` is room to measure in, at least `body` long.
    #[must_use]
    pub fn output_room(&self, body: usize, scratch: &mut [u8]) -> usize {
        let empty = ActionResult {
            output: Bytes(&[]),
            ..*self
        };
        let Some(room) = scratch.get_mut(..body) else {
            return 0;
        };
        let Ok(used) = encode_fields(&empty, room) else {
            return 0;
        };
        // The empty output took one byte, its length; `n` bytes take `n` and their length.
        let room = body - used + 1;
        let mut fits = room.saturating_sub(varint_len(room));
        while fits + 1 + varint_len(fits + 1) <= room {
            fits += 1;
        }
        fits
    }
}

/// `payload`, an action result too large for a body of `body` bytes, as a failed result that
/// fits, saying why ([`TooLarge`]), encoded into `out`: its length. `None` when `payload` is not
/// an action result, or not even that fits.
#[must_use]
pub fn fit_result(payload: &[u8], body: usize, out: &mut [u8]) -> Option<usize> {
    let result: ActionResult<'_> = orion_wire::Decode::decode(payload).ok()?;
    let too_large = TooLarge {
        action: result.action,
        size: result.output.len(),
        limit: result.output_room(body, out),
    };
    let mut words = Words::default();
    fmt::Write::write_fmt(&mut words, format_args!("{too_large}")).ok()?;
    let failed = ActionResult {
        outcome: Outcome::Failed,
        output: Bytes(&[]),
        detail: words.as_str(),
        code: 0,
        ..result
    };
    encode_fields(&failed, out.get_mut(..body)?).ok()
}

/// Words written into a fixed buffer: what does not fit is left off.
struct Words {
    bytes: [u8; 320],
    len: usize,
}

impl Default for Words {
    fn default() -> Self {
        Self {
            bytes: [0; 320],
            len: 0,
        }
    }
}

impl Words {
    fn as_str(&self) -> &str {
        let bytes = self.bytes.get(..self.len).unwrap_or_default();
        core::str::from_utf8(bytes).unwrap_or_default()
    }
}

impl fmt::Write for Words {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        for c in s.chars() {
            let mut utf8 = [0; 4];
            let c = c.encode_utf8(&mut utf8).as_bytes();
            let Some(to) = self.bytes.get_mut(self.len..self.len + c.len()) else {
                return Ok(());
            };
            to.copy_from_slice(c);
            self.len += c.len();
        }
        Ok(())
    }
}

/// How many bytes the wire's varint for `value` takes.
const fn varint_len(mut value: usize) -> usize {
    let mut len = 1;
    while value >= 0x80 {
        value >>= 7;
        len += 1;
    }
    len
}
