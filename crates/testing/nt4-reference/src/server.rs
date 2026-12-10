//! The reference server (`server/server.cpp`, built by `server/build.sh`) as a child process:
//! commands in, its lines out.

use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

/// How long anything here is waited for.
pub(crate) const WAIT: Duration = Duration::from_secs(15);

/// A running reference server.
pub(crate) struct Reference {
    child: Child,
    stdin: ChildStdin,
    lines: mpsc::Receiver<String>,
    /// Every line read, in order, for what a check looks back on.
    pub(crate) seen: Vec<String>,
}

impl Reference {
    /// Starts `binary` serving NT4 on 127.0.0.1:`port`, once it says it is ready.
    pub(crate) fn start(binary: &str, port: u16) -> Result<Self, String> {
        Self::start_with(binary, &[&port.to_string()])
    }

    /// Starts `binary` with `args` (see `server/server.cpp`), once it says it is ready.
    pub(crate) fn start_with(binary: &str, args: &[&str]) -> Result<Self, String> {
        let mut child = Command::new(binary)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|error| format!("{binary}: {error}"))?;
        let stdin = child.stdin.take().ok_or("no stdin")?;
        let stdout = child.stdout.take().ok_or("no stdout")?;
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        let mut reference = Self {
            child,
            stdin,
            lines,
            seen: Vec::new(),
        };
        reference.until("ready", |line| line.starts_with("ready ").then_some(()))?;
        Ok(reference)
    }

    /// Sends one command.
    pub(crate) fn send(&mut self, command: &str) -> Result<(), String> {
        writeln!(self.stdin, "{command}").map_err(|error| error.to_string())
    }

    /// Sends `command` and waits for its `ok`.
    pub(crate) fn ok(&mut self, command: &str) -> Result<(), String> {
        self.send(command)?;
        self.until(command, |line| {
            if line == "ok" {
                Some(Ok(()))
            } else if line.starts_with("error") {
                Some(Err(line.to_owned()))
            } else {
                None
            }
        })?
    }

    /// The server's clock, microseconds.
    pub(crate) fn now_us(&mut self) -> Result<i64, String> {
        self.send("now")?;
        self.until("now", |line| line.strip_prefix("now ")?.parse().ok())
    }

    /// The next line `wanted` takes, every line read kept in `seen`.
    pub(crate) fn until<T>(
        &mut self,
        what: &str,
        mut wanted: impl FnMut(&str) -> Option<T>,
    ) -> Result<T, String> {
        let deadline = Instant::now() + WAIT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let line = self
                .lines
                .recv_timeout(left)
                .map_err(|_| format!("{what}: not seen within {WAIT:?}"))?;
            let found = wanted(&line);
            self.seen.push(line);
            if let Some(found) = found {
                return Ok(found);
            }
        }
    }

    /// Ends it at once, as a robot's server that goes away.
    pub(crate) fn kill(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Reference {
    fn drop(&mut self) {
        let _ = writeln!(self.stdin, "quit");
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One `val` line: name, type, time, value.
pub(crate) fn value(line: &str) -> Option<(&str, &str, i64, &str)> {
    let (name, ty, time, _, value) = arrival(line)?;
    Some((name, ty, time, value))
}

/// One `val` line: name, type, time, arrived, value.
pub(crate) fn arrival(line: &str) -> Option<(&str, &str, i64, i64, &str)> {
    let mut words = line.strip_prefix("val ")?.splitn(6, ' ');
    let name = words.next()?;
    let ty = words.next()?;
    let time = words.next()?.parse().ok()?;
    let _server_time = words.next()?;
    let arrived = words.next()?.parse().ok()?;
    Some((name, ty, time, arrived, words.next().unwrap_or("")))
}
