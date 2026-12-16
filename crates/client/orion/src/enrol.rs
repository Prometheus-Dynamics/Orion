//! Enrolling an operator: [`Orion::enroll`] and [`Orion::enroll_with_everything`].

use crate::{Error, Orion, node};

impl Orion {
    /// Asks the board to enrol `public_key` as an operator called `name`.
    ///
    /// Who may ask: an administrator on the board (root, on the board's own socket), for any
    /// key, which is enrolled at once; or the operator itself, on a session signed with that
    /// key (`Options::identity`), which is enrolled at once if it gives `enrollment_key`, the
    /// cluster's enrollment key, and is `Pending` until someone on the board approves it if not.
    /// A key that was revoked stays `Revoked`. Asking again is harmless: the answer says where
    /// the operator is.
    ///
    /// # Errors
    ///
    /// Refused `denied` for anyone else; as [`Orion::clock`].
    pub fn enroll(
        &self,
        public_key: [u8; 32],
        name: &str,
        enrollment_key: Option<&[u8]>,
    ) -> Result<node::Enrollment, Error> {
        let at = self.welcomed().node.to_string();
        Ok(node::enroll(
            &self.client,
            &self.node,
            &at,
            public_key,
            name,
            enrollment_key,
            false,
        )?)
    }

    /// Asks the board to enrol `public_key` as an operator called `name` with everything, as
    /// a flash's seed is: read, every action, write and log in, whatever it was before.
    ///
    /// Who may ask: root on the board's own socket; and, while the security switch is off,
    /// any program on it, which could then log in as root anyway. It is how whoever turns the
    /// switch on lets the person in first.
    ///
    /// # Errors
    ///
    /// Refused `denied`, with words, for anyone else; as [`Orion::clock`].
    pub fn enroll_with_everything(
        &self,
        public_key: [u8; 32],
        name: &str,
    ) -> Result<node::Enrollment, Error> {
        let at = self.welcomed().node.to_string();
        Ok(node::enroll(
            &self.client,
            &self.node,
            &at,
            public_key,
            name,
            None,
            true,
        )?)
    }
}
