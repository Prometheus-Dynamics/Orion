//! The board's security switch, followed while node logic runs.
//!
//! The comm core ends and starts again when it is turned; node logic does not, since the
//! runs under way are its to keep. The little of it that follows the switch is turned here.

use std::time::{Duration, Instant};

use orion_config::{Security, SecurityView};
use orion_dial::MustBePinned;
use tracing::{info, warn};

use crate::Node;

/// How often the record is looked at.
const LOOK: Duration = Duration::from_secs(1);

/// What in node logic follows the switch.
pub(crate) struct Switch {
    /// Whether another node must be pinned to be connected to.
    check: MustBePinned,
    looked: Instant,
}

impl Switch {
    pub(crate) fn new(check: MustBePinned) -> Self {
        let looked = Instant::now();
        Self { check, looked }
    }
}

/// What the record makes of the switch: loudly when it is damaged.
pub(crate) fn say(view: &SecurityView) {
    if view.fault.is_some() {
        warn!("{view}");
    } else {
        info!("{view}");
    }
}

impl Node {
    /// Turns what follows the switch, if the switch was turned. Turned on, the sessions to
    /// other nodes made unchecked end, and are made again checked; what is already running,
    /// and every lease as it was written, stays.
    pub(crate) fn follow_switch(&mut self, now: Instant) {
        if now.duration_since(self.switch.looked) < LOOK {
            return;
        }
        self.switch.looked = now;
        let config = &mut self.settings.config;
        let Some(view) = config.security_view.turned() else {
            return;
        };
        say(&view);
        let on = view.security != Security::Off;
        config.security = view.security;
        config.security_view = view;
        self.switch.check.turn(on);
        self.logic
            .borrow_mut()
            .records
            .resources_mut()
            .bind_holders(on);
    }
}
