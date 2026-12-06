//! Zero-copy TX helpers on [`Link`] for `embedded-io` and `embedded-io-async` adapters.

use orion_wire::socket::LENGTH_LEN;

use crate::Link;
use crate::link::Sending;

pub(crate) enum SocketTx<'a> {
    Contiguous {
        own: bool,
        bytes: &'a [u8],
    },
    Split {
        own: bool,
        prefix: [u8; LENGTH_LEN],
        body: &'a [u8],
        at: usize,
    },
}

impl<const TX: usize> Link<TX> {
    /// Borrows the next queued socket frame directly out of `self.own` or `self.out`.
    /// Returns a single contiguous `[u32 LE len][frame]` slice whenever the frame fits with its
    /// 4-byte prefix (eliminating a separate 4-byte `write_all`), falling back to split slices
    /// only when `out_len > TX - LENGTH_LEN`.
    pub(crate) fn socket_tx_next(&mut self) -> Option<SocketTx<'_>> {
        let own = self.current()?;
        let at = match self.sending {
            Sending::Socket { at, .. } => at,
            _ => 0,
        };
        if own {
            let total = LENGTH_LEN + usize::from(self.own_len);
            if self.socket_prefix {
                return Some(SocketTx::Contiguous {
                    own: true,
                    bytes: self.own.get(at..total)?,
                });
            }
            let bytes = self.own.get(..usize::from(self.own_len))?;
            return Some(SocketTx::Split {
                own: true,
                prefix: (bytes.len() as u32).to_le_bytes(),
                body: bytes,
                at,
            });
        }
        if !self.out_prefixed && self.out_len <= TX.saturating_sub(LENGTH_LEN) {
            self.out.copy_within(..self.out_len, LENGTH_LEN);
            if let Some(head) = self.out.first_chunk_mut::<LENGTH_LEN>() {
                *head = (self.out_len as u32).to_le_bytes();
            }
            self.out_prefixed = true;
        }
        if self.out_prefixed {
            let total = LENGTH_LEN + self.out_len;
            return Some(SocketTx::Contiguous {
                own: false,
                bytes: self.out.get(at..total)?,
            });
        }
        let bytes = self.out.get(..self.out_len)?;
        Some(SocketTx::Split {
            own: false,
            prefix: (bytes.len() as u32).to_le_bytes(),
            body: bytes,
            at,
        })
    }

    /// Marks the active socket frame finished after its bytes have been written directly.
    pub(crate) fn socket_tx_done(&mut self, own: bool) {
        self.finished(own);
    }

    /// Borrows the next whole queued stream frame directly out of `self.own` or `self.out`
    /// when no partial byte-stream transmission is already in flight.
    pub(crate) fn stream_tx_whole(&mut self) -> Option<(bool, &[u8])> {
        if matches!(self.sending, Sending::Stream { .. }) {
            return None;
        }
        let own = self.current()?;
        let bytes = if own {
            self.own_frame_bytes()?
        } else {
            self.out_frame_bytes()?
        };
        Some((own, bytes))
    }

    /// Whether a partial `StreamDevice::transmit` call is currently mid-frame.
    pub(crate) const fn stream_tx_in_flight(&self) -> bool {
        matches!(self.sending, Sending::Stream { .. })
    }

    /// Whether no stream frame is in flight or waiting in `own` or `out`.
    pub(crate) const fn stream_tx_idle(&self) -> bool {
        self.own_len == 0 && self.out_len == 0 && !self.stream_tx_in_flight()
    }

    /// Marks the active stream frame finished after its COBS bytes have been written directly.
    pub(crate) fn stream_tx_done(&mut self, own: bool) {
        self.finished(own);
    }

    /// Number of [`Link::send_with`] calls rejected with [`crate::SendError::Busy`] (wrapping).
    #[must_use]
    pub const fn busy_drops(&self) -> u32 {
        self.busy_drops
    }

    /// Resets the [`Link::busy_drops`] counter to zero.
    pub fn reset_busy_drops(&mut self) {
        self.busy_drops = 0;
    }
}
