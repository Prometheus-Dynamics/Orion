//! The comm core as a program under a service manager: started, said ready, kept alive and
//! stopped on a signal.

#[cfg(feature = "systemd")]
use std::rc::Rc;
#[cfg(feature = "systemd")]
use std::time::Duration;

#[cfg(feature = "systemd")]
use tracing::info;

#[cfg(feature = "systemd")]
use crate::error::failed;
#[cfg(feature = "systemd")]
use crate::{CommCore, CommSettings, StartError, systemd};

/// What the board's security record makes of the switch: loudly when it is damaged, since the
/// switch is then on whatever the record meant.
#[cfg(any(feature = "systemd", feature = "recovery"))]
pub(crate) fn say_security(view: &orion_config::SecurityView) {
    if view.fault.is_some() {
        tracing::warn!("{view}");
    } else {
        tracing::info!("{view}");
    }
}

/// Waits until the board's security switch is turned from what `view` found, and says so.
///
/// Every part of the comm core took the switch when it started, and a session was let in by
/// it, so a turn is followed by the whole program ending and its supervisor starting it again:
/// nothing that was let in under the one is there under the other. Seen twice, a second
/// apart, so that the program asking for the turn has its answer first.
#[cfg(any(feature = "systemd", feature = "recovery"))]
pub(crate) async fn security_turned(view: &orion_config::SecurityView) {
    let mut seen = false;
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        let Some(now) = view.turned() else {
            seen = false;
            continue;
        };
        if std::mem::replace(&mut seen, true) {
            tracing::warn!("{now}: ending every session, to start again with it");
            return;
        }
    }
}

/// Runs the comm core until `stop` finishes, or the board's security switch is turned
/// (`orion_config::SecurityView::turned`): its supervisor starts it again. Starts it, tells `notifier` it is ready, says it
/// is alive every `watchdog`, and says it is stopping at the end. Must be called inside a
/// `LocalSet` on a current-thread runtime.
///
/// The "alive" message comes from the comm core's own thread. If that thread is stuck, the
/// messages stop, and that is the point: the service manager restarts a comm core that no
/// longer turns.
///
/// # Errors
///
/// If the comm core could not start.
#[cfg(feature = "systemd")]
pub async fn run_until(
    settings: CommSettings,
    notifier: Option<systemd::Notifier>,
    watchdog: Option<Duration>,
    stop: impl Future<Output = ()>,
) -> Result<(), StartError> {
    let view = settings.config.security_view.clone();
    let core = CommCore::start(settings).await?;
    let notifier = notifier.map(Rc::new);
    if let Some(notifier) = &notifier {
        notifier.ready(&core.summary());
    }
    let alive = match (&notifier, watchdog) {
        (Some(notifier), Some(interval)) => {
            let notifier = notifier.clone();
            Some(tokio::task::spawn_local(async move {
                loop {
                    notifier.alive();
                    tokio::time::sleep(interval).await;
                }
            }))
        }
        _ => None,
    };
    let why = tokio::select! {
        () = stop => "stopping",
        () = security_turned(&view) => "the security switch was turned: starting again",
    };
    if let Some(notifier) = &notifier {
        notifier.stopping(why);
    }
    if let Some(alive) = alive {
        alive.abort();
    }
    drop(core);
    Ok(())
}

/// The comm core as a program: reads the service manager's variables, runs until `SIGTERM` or
/// `SIGINT`, and returns. Settings nobody read are logged, so a typo is seen.
///
/// # Errors
///
/// If the runtime or the comm core could not start.
#[cfg(feature = "systemd")]
pub fn run(settings: CommSettings, unknown: &[orion_config::Warning]) -> Result<(), StartError> {
    use tokio::signal::unix::{SignalKind, signal};
    let settings = settings.told_unread(unknown);
    say_security(&settings.config.security_view);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(4)
        .enable_all()
        .build()
        .map_err(|error| failed("runtime", error))?;
    tokio::task::LocalSet::new().block_on(&runtime, async {
        let mut terminate =
            signal(SignalKind::terminate()).map_err(|error| failed("signals", error))?;
        let mut interrupt =
            signal(SignalKind::interrupt()).map_err(|error| failed("signals", error))?;
        let stop = async {
            tokio::select! {
                _ = terminate.recv() => info!("asked to stop"),
                _ = interrupt.recv() => info!("interrupted"),
            }
        };
        run_until(
            settings,
            systemd::Notifier::from_env(),
            systemd::watchdog_interval_from_env(),
            stop,
        )
        .await
    })
}
