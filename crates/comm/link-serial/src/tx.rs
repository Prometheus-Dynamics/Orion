//! COBS frame encoding and coalesced bulk TX flushing for [`crate::StreamCarrier`].

use std::io;
use std::rc::Rc;

use orion_wire::StreamEncoder;

use crate::carrier::{ByteStream, Shared};

/// Marks `shared.failed` if a write is cancelled mid-await (for example by a write deadline or
/// session abort), guarded by `Rc::ptr_eq` so a stale writer never poisons a newly reopened stream.
struct FailOnDrop<'a, S> {
    shared: &'a Shared<S>,
    stream: &'a Rc<S>,
    armed: bool,
}

impl<S> Drop for FailOnDrop<'_, S> {
    fn drop(&mut self) {
        if self.armed
            && self
                .shared
                .stream
                .borrow()
                .as_ref()
                .is_some_and(|cur| Rc::ptr_eq(cur, self.stream))
        {
            self.shared.failed.set(true);
        }
    }
}

/// Flushes `out[..len]` to `stream`, appending one trailing `0x00` short-packet pad when a
/// completed COBS frame ends on a 64-byte USB bulk packet boundary.
pub(crate) async fn flush_out<S: ByteStream>(
    shared: &Shared<S>,
    stream: &Rc<S>,
    out: &mut [u8],
    mut len: usize,
) -> io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    // If a completed COBS frame lands on a 64-byte USB packet boundary (which covers 64 B FS,
    // 512 B HS, and 1024 B SS bulk packets), append one extra 0x00 delimiter so bulk USB
    // endpoints always see a short packet without a separate ZLP syscall.
    if len >= 2 && out[len - 1] == 0 && len.is_multiple_of(64) && len < out.len() {
        out[len] = 0;
        len += 1;
    }
    let mut guard = FailOnDrop {
        shared,
        stream,
        armed: false,
    };
    let mut sent = 0;
    while sent < len {
        guard.armed = true;
        match stream.write(&out[sent..len]).await {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(wrote) => {
                sent += wrote;
                shared.count(|stats| stats.bytes_tx += wrote as u64);
            }
            Err(error) => return Err(error),
        }
    }
    guard.armed = false;
    Ok(())
}

/// Writes `frame` to the stream, encoded, through `out`.
pub(crate) async fn write_frame<S: ByteStream>(
    shared: &Shared<S>,
    stream: &Rc<S>,
    out: &mut [u8],
    frame: &[u8],
) -> io::Result<()> {
    // The leading delimiter ends any noise since the last frame, so it cannot spoil this one.
    let mut encoder = StreamEncoder::for_frame(frame).with_leading_delimiter();
    let cap = out.len().saturating_sub(1);
    loop {
        let len = encoder.fill(&mut out[..cap]);
        if len == 0 {
            return Ok(());
        }
        flush_out(shared, stream, out, len).await?;
        if encoder.is_done() {
            return Ok(());
        }
    }
}

/// Coalesces `frame` into `out[..*pending]` while `more` is `true`, flushing once the buffer
/// would overflow or `more` is `false`.
pub(crate) async fn write_frame_more<S: ByteStream>(
    shared: &Shared<S>,
    stream: &Rc<S>,
    out: &mut [u8],
    pending: &mut usize,
    frame: &[u8],
    more: bool,
) -> io::Result<()> {
    let cap = out.len().saturating_sub(1);
    let need = frame.len() + frame.len().div_ceil(254) + 2;
    if *pending > 0 && *pending + need > cap {
        let len = std::mem::replace(pending, 0);
        flush_out(shared, stream, out, len).await?;
    }
    if need <= cap {
        let mut encoder = StreamEncoder::for_frame(frame);
        if *pending == 0 {
            encoder = encoder.with_leading_delimiter();
        }
        let n = encoder.fill(&mut out[*pending..cap]);
        *pending += n;
        if !more {
            let len = std::mem::replace(pending, 0);
            flush_out(shared, stream, out, len).await?;
        }
        return Ok(());
    }
    write_frame(shared, stream, out, frame).await
}
