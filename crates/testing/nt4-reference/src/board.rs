//! A comm core in client form, joined to the reference server, or in server form with the
//! reference as its client: in a thread of its own.

use std::path::PathBuf;
use std::sync::mpsc;

use orion_comm_app::{CommCore, CommSettings};
use orion_config::Source;
use orion_scratch::Scratch;

/// What the board maps: the four types both ways, and a field marked `*`.
const MAPPING: &str = "\
nt4.name = reference
nt4.period_ms = 10
nt4.publish = ref.out:d=double@/Ref/out/d, ref.out:da=double[]@/Ref/out/da, \
              ref.out:s=string@/Ref/out/s, ref.out:sa=string[]@/Ref/out/sa, \
              *ref.burst:n=double@/Ref/burst
nt4.accept = ref.in:d=double@/Ref/in/d, ref.in:da=double[]@/Ref/in/da, \
             ref.in:s=string@/Ref/in/s, ref.in:sa=string[]@/Ref/in/sa
";

pub(crate) struct Board {
    pub(crate) socket: PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// Last: the thread is joined before it goes.
    _dir: Scratch,
}

impl Board {
    pub(crate) fn start(port: u16) -> Result<Self, String> {
        Self::start_with(&format!("nt4.server = 127.0.0.1:{port}\n{MAPPING}"))
    }

    /// A comm core in server form on 127.0.0.1:`port`, sending `ref.out`'s `d` and `s`, and
    /// every sample of `ref.burst`'s `n`.
    pub(crate) fn serving(port: u16) -> Result<Self, String> {
        Self::start_with(&format!(
            "nt4.listen = 127.0.0.1:{port}\n\
             nt4.publish = ref.out:d=double@/Ref/out/d, ref.out:s=string@/Ref/out/s, \
             *ref.burst:n=double@/Ref/burst\n"
        ))
    }

    /// A comm core with `nt4` for its NT4 settings.
    pub(crate) fn start_with(nt4: &str) -> Result<Self, String> {
        let dir = Scratch::new("nt4-reference");
        let text = format!(
            "node.name = board\nsocket = {0}/orion.sock\nstate.dir = {0}/state\n{nt4}",
            dir.display()
        );
        let mut source = Source::parse(&text, Vec::new()).map_err(|e| e.to_string())?;
        let settings = CommSettings::from_source(&mut source).map_err(|e| e.to_string())?;
        let (ready, started) = mpsc::channel();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            tokio::task::LocalSet::new().block_on(&runtime, async move {
                match CommCore::start(settings).await {
                    Ok(core) => {
                        let _ = ready.send(Ok(core.socket().to_owned()));
                        let _ = stopped.await;
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error.to_string()));
                    }
                }
            });
        });
        let socket = started.recv().map_err(|e| e.to_string())??;
        Ok(Self {
            socket,
            stop: Some(stop),
            thread: Some(thread),
            _dir: dir,
        })
    }
}

impl Drop for Board {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
