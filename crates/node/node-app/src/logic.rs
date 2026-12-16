//! What node logic keeps, and how a frame from the comm core reaches the part it is for.

use std::fmt::Write as _;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use orion_action_forward::Forwards;
use orion_action_list::{Actions, Event};
use orion_audit::{Audit, Entry, Who};
use orion_connect::{ClientError, Cx, Handler, Incoming};
use orion_dial::Dialer;
use orion_executors::Workloads;
use orion_file_roots::Roots;
use orion_file_store::Files;
use orion_files_sink::Sinks;
use orion_msg_actions::{Cancel, Claim, Register, Run, Target};
use orion_msg_files::{FileBegin, FileCommit, FileFetch, FileStatus, FileTaken};
use orion_msg_peers::PeerForgive;
use orion_msg_records::{NodeRecord, Put, RecordClass, ResourceRecord};
use orion_msg_session::{NodeGone, NodeQuiet, NodeRequest};
use orion_msg_topics::{Field, FieldType};
use orion_msg_workloads::{WorkloadPut, WorkloadRemove};
use orion_reply::{Asked, Out};
use orion_store::Store;
use orion_topics::Publisher;
use orion_types::{Error, NodeName, SampleTime};
use orion_wire::{Decode, kind};
use shm_ring::FieldId;

use crate::answer::Through;
use crate::peers::Peers;
use crate::records::Records;
use crate::send::{Sends, Via};
use crate::served::Served;

/// The fields of the topic of action runs.
///
/// - `event`: one line for each thing that happens to a run:
///   `<run> <action> <node|resource>:<target> <percent> <outcome or -> <message>`.
/// - `running`: how many runs are under way.
pub(crate) const ACTION_FIELDS: [Field<'static>; 2] = [
    Field {
        name: "event",
        ty: FieldType::Text,
        unit: "",
        type_name: "",
    },
    Field {
        name: "running",
        ty: FieldType::Int,
        unit: "",
        type_name: "",
    },
];

pub(crate) fn wall() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
}

/// Says on the topic what happened to runs.
pub(crate) fn publish(topic: &mut Publisher, events: &[Event], running: usize) {
    if events.is_empty() {
        return;
    }
    let mut line = String::new();
    for event in events {
        line.clear();
        let (sort, target) = match &event.target {
            Target::Node(node) => ("node", node.as_str()),
            Target::Resource(resource) => ("resource", resource.as_str()),
        };
        let _ = write!(
            line,
            "{} {} {sort}:{target} {} ",
            event.run, event.name, event.percent
        );
        match event.outcome {
            Some(outcome) => {
                let _ = write!(line, "{outcome:?} ");
            }
            None => line.push_str("- "),
        }
        // Whatever does not fit is cut, at a character.
        let room = 500_usize.saturating_sub(line.len());
        let mut end = event.message.len().min(room);
        while !event.message.is_char_boundary(end) {
            end -= 1;
        }
        line.push_str(&event.message[..end]);
        let _ = topic.publish(FieldId(0), SampleTime::now(), line.as_bytes());
    }
    let _ = topic.publish(
        FieldId(1),
        SampleTime::now(),
        &(running as i64).to_le_bytes(),
    );
}

/// The files a workload may need, as the node's store has them.
struct OnBoard<'a>(&'a Files);

impl orion_executors::Board for OnBoard<'_> {
    fn has(&self, name: &str, digest: &[u8; 32]) -> bool {
        // Held inline: no allocation for the look.
        orion_types::FileName::new(name).is_ok_and(|name| self.0.has(&name, digest))
    }
}

/// O(1) dispatch target for a `NodeRequest` kind, built at compile time from each subsystem's
/// `KINDS` table so it stays automatically synchronized without per-request linear slice scans.
#[derive(Clone, Copy)]
enum Route {
    Records,
    Workloads,
    Peers,
    PeersAsked,
    FilePull,
    Sinks,
    Files,
    Actions,
}

const DISPATCH: [Route; 256] = {
    let mut table = [Route::Actions; 256];
    let groups: &[(&[u8], Route)] = &[
        (Records::KINDS, Route::Records),
        (Workloads::KINDS, Route::Workloads),
        (Peers::KINDS, Route::Peers),
        (Peers::ASKED, Route::PeersAsked),
        (Sinks::KINDS, Route::Sinks),
        (Files::KINDS, Route::Files),
    ];
    let mut g = 0;
    while g < groups.len() {
        let (kinds, route) = groups[g];
        let mut i = 0;
        while i < kinds.len() {
            table[kinds[i] as usize] = route;
            i += 1;
        }
        g += 1;
    }
    table[kind::FILE_PULL as usize] = Route::FilePull;
    table
};

/// Everything node logic keeps.
pub(crate) struct Logic {
    pub(crate) records: Records,
    pub(crate) actions: Actions,
    pub(crate) files: Files,
    pub(crate) sinks: Sinks,
    /// The image's roots, `roots/<name>/`.
    pub(crate) roots: Roots,
    #[cfg(feature = "slow")]
    slow: std::sync::Arc<std::sync::atomic::AtomicU64>,
    #[cfg(feature = "slow")]
    unanswered: std::sync::Arc<crate::slow::Unanswered>,
    /// The runs of `files.send`.
    pub(crate) sends: Sends,
    pub(crate) workloads: Workloads,
    /// When the workloads' files were last looked at: at how many commits, and when.
    reviewed_commits: u64,
    reviewed_ms: u64,
    #[cfg(feature = "pull")]
    pulling: crate::pull::Pulling,
    pub(crate) forwards: Forwards,
    pub(crate) peers: Peers,
    apps: crate::apps::Apps,
    audit: Option<Audit>,
    /// What was served at the last good run, and the window after a restart.
    pub(crate) served: Served,
    started: Instant,
    steps: crate::clock::StepWatch,
    scratch: Vec<u8>,
    /// What the refusal being made says besides its code.
    said: Option<String>,
}

impl Logic {
    /// The kinds node logic answers.
    #[cfg(feature = "pull")]
    pub(crate) const KINDS: &'static [u8] = &[
        kind::PUT,
        kind::GET,
        kind::WATCH,
        kind::ACTION_REGISTER,
        kind::ACTION_RUN,
        kind::ACTION_PROGRESS,
        kind::ACTION_RESULT,
        kind::ACTION_CANCEL,
        kind::ACTION_ATTACH,
        kind::ACTION_CALLER_GONE,
        kind::FILE_BEGIN,
        kind::FILE_CHUNK,
        kind::FILE_COMMIT,
        kind::FILE_SINK,
        kind::FILE_STATUS,
        kind::WORKLOAD_PUT,
        kind::WORKLOAD_REMOVE,
        kind::EXECUTOR_OFFER,
        kind::EXECUTOR_REPORT,
        kind::EXECUTOR_INVENTORY,
        kind::FILE_PULL,
        kind::PEER_SYNC,
        kind::PEER_OBSERVED,
        kind::PEER_STATUS,
        kind::PEER_FORGIVE,
    ];

    /// The kinds node logic answers.
    #[cfg(not(feature = "pull"))]
    pub(crate) const KINDS: &'static [u8] = &[
        kind::PUT,
        kind::GET,
        kind::WATCH,
        kind::ACTION_REGISTER,
        kind::ACTION_RUN,
        kind::ACTION_PROGRESS,
        kind::ACTION_RESULT,
        kind::ACTION_CANCEL,
        kind::ACTION_ATTACH,
        kind::ACTION_CALLER_GONE,
        kind::FILE_BEGIN,
        kind::FILE_CHUNK,
        kind::FILE_COMMIT,
        kind::FILE_SINK,
        kind::FILE_STATUS,
        kind::WORKLOAD_PUT,
        kind::WORKLOAD_REMOVE,
        kind::EXECUTOR_OFFER,
        kind::EXECUTOR_REPORT,
        kind::EXECUTOR_INVENTORY,
        kind::PEER_SYNC,
        kind::PEER_OBSERVED,
        kind::PEER_STATUS,
        kind::PEER_FORGIVE,
    ];

    pub(crate) fn new(
        store: Store,
        node: NodeName,
        files: Files,
        audit: Option<Audit>,
        dialer: Dialer,
        stop_grace: Duration,
        peers: Peers,
    ) -> Self {
        // What should run here is in the store. It is adopted from the executors that are
        // still connected, or started, once they have said what they have.
        let workloads = Workloads::restored(
            node.clone(),
            orion_executors::RestartConfig {
                stop_grace_ms: stop_grace.as_millis() as u64,
                ..orion_executors::RestartConfig::default()
            },
            &store,
            &OnBoard(&files),
            0,
        );
        #[cfg(feature = "slow")]
        let (slow, unanswered) = (
            crate::slow::delay(node.as_str()),
            crate::slow::unanswered_gets(node.as_str()),
        );
        Self {
            workloads,
            reviewed_commits: 0,
            reviewed_ms: 0,
            records: Records::new(store),
            forwards: Forwards::new(dialer),
            peers,
            apps: crate::apps::Apps::default(),
            actions: Actions::new(node),
            files,
            sinks: Sinks::default(),
            roots: Roots::new(Vec::new(), 0),
            #[cfg(feature = "slow")]
            unanswered,
            #[cfg(feature = "slow")]
            slow,
            sends: Sends::default(),
            #[cfg(feature = "pull")]
            pulling: crate::pull::Pulling::default(),
            audit,
            served: Served::none(),
            started: Instant::now(),
            scratch: vec![0; 64 * 1024],
            said: None,
            steps: crate::clock::StepWatch::default(),
        }
    }

    /// Moves what is kept on the wall clock, if that clock was stepped (`clock`).
    pub(crate) fn clock_step(&mut self) {
        let (wall_ms, now) = (wall().as_millis() as u64, self.now_ms());
        if let Some(by) = self.steps.stepped(wall_ms, now) {
            self.records.clock_stepped(by, wall_ms);
            self.peers.clock_stepped(by);
        }
    }

    /// Milliseconds on a clock that only goes forward: what deadlines are kept on.
    pub(crate) fn now_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    /// How long until the next deadline: a run that times out, a workload to start again.
    pub(crate) fn next_deadline(&self) -> Option<Duration> {
        [
            self.actions.next_deadline(),
            self.workloads.next_deadline(),
            self.workloads.placement_deadline(),
            self.records.reclaim_at(),
        ]
        .into_iter()
        .flatten()
        .min()
        .map(|due| Duration::from_millis(due.saturating_sub(self.now_ms())))
        .into_iter()
        .chain(self.peers.next_deadline().map(|due| {
            // Sync keeps its times on the wall clock.
            Duration::from_millis(due.saturating_sub(wall().as_millis() as u64))
        }))
        .min()
    }

    /// Starts again the workloads that are due.
    pub(crate) fn restarts(&mut self, out: &mut dyn Out) {
        let (now, wall_ms) = (self.now_ms(), wall().as_millis() as u64);
        self.records.reclaim(now, wall_ms, out);
        self.workloads
            .tick(self.records.store_mut(), now, wall_ms, out);
        // A workload starts only when its files are here. Looked at when a file has been
        // put in place, and every second besides, since a file can also go away.
        let commits = self.files.commits();
        if commits != self.reviewed_commits || now.saturating_sub(self.reviewed_ms) >= 1_000 {
            (self.reviewed_commits, self.reviewed_ms) = (commits, now);
            self.workloads.review(
                &OnBoard(&self.files),
                self.records.store_mut(),
                wall_ms,
                out,
            );
        }
        self.records.publish(out);
    }

    /// Peer sync: what the links heard, and what changed here.
    pub(crate) fn sync(&mut self, out: &mut dyn Out) {
        let wall_ms = wall().as_millis() as u64;
        self.peers.turn(&mut self.records, wall_ms, out);
        // Which workloads are this node's, now that the records may say otherwise.
        if self.records.take_placement_due() {
            self.workloads.records_changed();
        }
        let now = self.now_ms();
        if self.workloads.place_due()
            || self
                .workloads
                .placement_deadline()
                .is_some_and(|due| due <= now)
        {
            self.workloads.place(
                self.records.store_mut(),
                &OnBoard(&self.files),
                now,
                wall_ms,
                out,
            );
            // What placement said is told to watchers and peers at once.
            self.peers.turn(&mut self.records, wall_ms, out);
            let _ = self.records.take_placement_due();
        }
    }

    pub(crate) fn forget_sessions(&mut self) {
        let now = self.now_ms();
        // What was served a moment ago is coming back, as is what the list says.
        let serving = self.serving();
        self.served.restart(serving, now);
        self.peers
            .forget_sessions(self.records.store_mut(), wall().as_millis() as u64);
        self.records.forget_sessions(now, wall().as_millis() as u64);
        self.actions.forget_sessions();
        self.forwards.forget_sessions();
        self.sinks.forget_sessions();
        self.roots.gives.forget();
        self.sends.forget();
        self.workloads.forget_sessions(now);
        #[cfg(feature = "pull")]
        self.pulling.forget_sessions();
    }

    #[cfg(feature = "pull")]
    fn pull(&mut self, asked: &Asked<'_>, out: &mut dyn Out) -> Result<(), Error> {
        self.pulling.request(asked, &mut self.files, out)
    }

    #[cfg(not(feature = "pull"))]
    fn pull(&mut self, _asked: &Asked<'_>, _out: &mut dyn Out) -> Result<(), Error> {
        Err(Error::Unsupported)
    }

    /// Takes what the fetches under way reported.
    pub(crate) fn fetches(&mut self, out: &mut dyn Out) {
        #[cfg(feature = "pull")]
        self.pulling.poll(&mut self.files, out);
        #[cfg(not(feature = "pull"))]
        let _ = out;
    }

    /// Whether the node is fetching a file.
    pub(crate) fn fetching(&self) -> bool {
        #[cfg(feature = "pull")]
        return self.pulling.active();
        #[cfg(not(feature = "pull"))]
        false
    }

    /// Carries a run to the node that has the action: the node the run names, or the node
    /// the resource it names is on.
    fn forward(&mut self, asked: &Asked<'_>) -> Result<(), Error> {
        let run: Run<'_> = asked.body()?;
        if asked.app() {
            // The other node would see this one, and not that an app asks.
            return Err(Error::Denied);
        }
        let store = self.records.store();
        let node = match &run.target {
            Target::Node(node) => node.clone(),
            Target::Resource(resource) => {
                let record = store
                    .get(RecordClass::Resource, resource.as_str())
                    .ok_or(Error::NotFound)?;
                ResourceRecord::decode(&record.value)?.node
            }
        };
        if node == *store.node() {
            // It would be here, and it is not.
            return Err(Error::NotFound);
        }
        let record = store
            .get(RecordClass::Node, node.as_str())
            .ok_or(Error::NotFound)?;
        let address = NodeRecord::decode(&record.value)?.address;
        if address.is_empty() {
            return Err(Error::NotFound);
        }
        // The other node is told who asked, so that it hears when they are gone.
        let token = self.actions.caller_token(asked)?;
        self.forwards.run(asked, token, &node, address)
    }

    /// Tells the other nodes that carried runs for callers who ended since the last call.
    fn pass_ended(&mut self) {
        for token in self.actions.take_ended() {
            self.forwards.caller_gone(token);
        }
    }

    fn request(&mut self, asked: &Asked<'_>, out: &mut dyn Out) {
        self.clock_step();
        // A forced remove drops a record whatever is true of the run: what it leaves behind
        // is looked at before it is gone, for the audit log.
        let mut left = (asked.kind == kind::WORKLOAD_REMOVE)
            .then(|| asked.body::<WorkloadRemove>().ok())
            .flatten()
            .filter(|remove| remove.force)
            .and_then(|remove| {
                let tracked = self.workloads.tracker().get(&remove.name)?;
                Some(if tracked.run {
                    format!("ok: a run was left {:?}", tracked.state)
                } else {
                    "ok: nothing was running".to_owned()
                })
            });
        let answered = if let Some(restoring) = self.restoring_read(asked) {
            Err(restoring)
        } else if let Err(refused) = self.apps.allowed(asked, self.records.resources()) {
            Err(refused)
        } else {
            match DISPATCH[usize::from(asked.kind)] {
                Route::Records => {
                    let clock = (wall().as_millis() as u64, self.now_ms());
                    let actions = &self.actions;
                    let in_flight = |session, names: &[String]| actions.asked_by(session, names);
                    self.records.request(asked, clock, &in_flight, out)
                }
                Route::Workloads => {
                    let (now, wall_ms) = (self.now_ms(), wall().as_millis() as u64);
                    let answered = self.workloads.request(
                        asked,
                        self.records.store_mut(),
                        &OnBoard(&self.files),
                        now,
                        wall_ms,
                        out,
                    );
                    // What should run is a record: watchers are told and it is saved.
                    self.records.publish(out);
                    answered
                }
                Route::Peers => {
                    self.peers
                        .request(asked, &mut self.records, wall().as_millis() as u64, out)
                }
                Route::PeersAsked => {
                    self.peers
                        .ask(asked, &self.records, wall().as_millis() as u64, out)
                }
                Route::FilePull => self.pull(asked, out),
                Route::Sinks => self.sinks.request(asked, out),
                Route::Files => {
                    // A file for a root is the root's, one for a receiver goes straight to it, and
                    // any other is the store's.
                    match self.roots.pass(asked, out) {
                        Ok(false) => match self.sinks.pass(asked, out) {
                            Ok(false) => self.files.request(asked, out),
                            passed => {
                                self.said = self.sinks.take_said();
                                passed.map(|_| ())
                            }
                        },
                        passed => passed.map(|_| ()),
                    }
                }
                Route::Actions => {
                    if let Some(words) = self.lost_action(asked) {
                        self.said = Some(words);
                        Err(Error::LeaseLost)
                    } else {
                        let now = self.now_ms();
                        let answered = self.actions.request(asked, now, out);
                        if let Some(words) = self.actions.take_said() {
                            self.said = Some(words);
                        }
                        match answered {
                            // Not an action of this node's: another node's, perhaps.
                            Err(Error::NotFound) if asked.kind == kind::ACTION_RUN => {
                                // The words are for a run found nowhere.
                                let near = self.said.take();
                                let forwarded = self.forward(asked);
                                if forwarded == Err(Error::NotFound) {
                                    self.said = near;
                                }
                                forwarded
                            }
                            Err(Error::NotFound) if asked.kind == kind::ACTION_CANCEL => asked
                                .body::<Cancel>()
                                .ok()
                                .filter(|cancel| self.forwards.cancel(asked.session, cancel.call))
                                .map(|_| ())
                                .ok_or(Error::NotFound),
                            answered => answered,
                        }
                    }
                }
            }
        };
        let answered = self.restoring_run(asked, answered);
        if answered == Err(Error::Restoring) {
            self.said = None;
        }
        self.pass_ended();
        if let Some(audit) = &self.audit
            && let Some((did, what)) = done(asked)
        {
            let result = answered.map_or_else(
                |error| error.to_string(),
                |()| left.take().unwrap_or_else(|| "ok".to_owned()),
            );
            audit.record(&Entry {
                time_ms: wall().as_millis() as u64,
                who: who(asked),
                did,
                what: &what,
                result: &result,
            });
        }
        if let Err(error) = answered {
            let said = self.said.take().or_else(|| self.records.take_detail());
            match said.or_else(|| self.workloads.take_said()) {
                Some(words) => out.refuse_with(asked, error, &words),
                None => out.refuse(asked, error),
            }
        }
    }

    /// The words a run is refused with when its session lost the lease of the resource that
    /// offers the action while it was quiet.
    fn lost_action(&self, asked: &Asked<'_>) -> Option<String> {
        if asked.kind != kind::ACTION_RUN {
            return None;
        }
        let run: Run<'_> = asked.body().ok()?;
        self.records.resources().lost_action(
            self.records.store(),
            asked.session,
            run.name.as_str(),
            wall().as_millis() as u64,
        )
    }
}

/// Who asked, as the comm core named them.
fn who<'a>(asked: &Asked<'a>) -> Who<'a> {
    // The bits of `orion_check::PrincipalClass`.
    match asked.class {
        2 | 4 => Who::Local(asked.uid),
        8 => Who::Operator(asked.caller),
        16 => Who::Peer(asked.caller),
        32 => Who::Device(asked.caller),
        64 => Who::App(asked.uid),
        _ => Who::Anonymous,
    }
}

fn target(target: &Target) -> String {
    match target {
        Target::Node(node) => format!("node:{node}"),
        Target::Resource(resource) => format!("resource:{resource}"),
    }
}

/// What a request does and to what, for the audit log. `None` for what changes nothing, and
/// for what is said many times in the course of one thing: a chunk, a word of progress.
fn done(asked: &Asked<'_>) -> Option<(&'static str, String)> {
    match asked.kind {
        kind::PUT => {
            let put: Put<'_> = asked.body().ok()?;
            let mut what = String::new();
            for (index, entry) in put.records.iter().flatten().enumerate() {
                if index == 4 {
                    let _ = write!(what, " and {} more", put.records.len() - 4);
                    break;
                }
                if index != 0 {
                    what.push(' ');
                }
                let verb = if entry.deleted { "-" } else { "" };
                let _ = write!(what, "{verb}{:?}/{}", entry.class, entry.key);
            }
            Some(("put", what))
        }
        kind::ACTION_REGISTER => {
            let register: Register<'_> = asked.body().ok()?;
            Some((
                "register",
                format!("{} {}", register.name, target(&register.target)),
            ))
        }
        kind::ACTION_RUN => {
            let run: Run<'_> = asked.body().ok()?;
            let mut what = format!("{} {}", run.name, target(&run.target));
            // What a run on the roots changes is said with it.
            if orion_file_roots::actions::ours(run.name.as_str()) {
                let args = String::from_utf8_lossy(&run.args.0[..run.args.0.len().min(300)]);
                let _ = write!(what, " {args}");
            }
            Some(("run", what))
        }
        kind::ACTION_CANCEL => {
            let cancel: Cancel = asked.body().ok()?;
            Some(("cancel", format!("run {}", cancel.call)))
        }
        kind::FILE_BEGIN => {
            let begin: FileBegin = asked.body().ok()?;
            Some((
                "file",
                format!("{} ({} bytes)", begin.destination, begin.size),
            ))
        }
        kind::FILE_COMMIT => {
            let commit: FileCommit = asked.body().ok()?;
            Some(("commit", format!("transfer {:016x}", commit.transfer)))
        }
        kind::WORKLOAD_PUT => {
            let put: WorkloadPut<'_> = asked.body().ok()?;
            Some(("workload", format!("{} ({})", put.name, put.kind)))
        }
        kind::WORKLOAD_REMOVE => {
            let remove: WorkloadRemove = asked.body().ok()?;
            let how = if remove.force { " by force" } else { "" };
            Some(("remove", format!("{}{how}", remove.name)))
        }
        kind::PEER_FORGIVE => {
            let forgive: PeerForgive = asked.body().ok()?;
            Some(("forgive", format!("node:{}", forgive.node)))
        }
        _ => None,
    }
}

impl Handler for Logic {
    fn kinds(&self) -> &'static [u8] {
        // Besides what the comm core passes on: what node logic is told as a client, as the
        // program behind `files.send`.
        &[
            kind::NODE_REQUEST,
            kind::NODE_GONE,
            kind::NODE_QUIET,
            kind::ACTION_CLAIM,
            kind::ACTION_CANCEL,
            kind::FILE_STATUS,
            kind::FILE_FETCH,
            kind::FILE_TAKEN,
            kind::FILE_OFFERED,
        ]
    }

    fn handle(&mut self, frame: &Incoming<'_>, cx: &mut Cx<'_>) -> Result<(), ClientError> {
        #[cfg(feature = "slow")]
        crate::slow::wait(&self.slow);
        let now = self.now_ms();
        match frame.kind() {
            kind::ACTION_CLAIM => {
                let claim: Claim<'_> = frame.body()?;
                if orion_file_roots::actions::ours(claim.name.as_str()) {
                    return self.roots.claim(&claim, &mut Via::Cx(cx));
                }
                return self
                    .sends
                    .claim(&claim, &self.files, &self.sinks, now, &mut Via::Cx(cx));
            }
            kind::ACTION_CANCEL => {
                let cancel: Cancel = frame.body()?;
                return self.sends.cancel(cancel.call, &mut Via::Cx(cx));
            }
            kind::FILE_STATUS => {
                let status: FileStatus<'_> = frame.body()?;
                return self.sends.status(&status, now, &mut Via::Cx(cx));
            }
            kind::FILE_FETCH => {
                let fetch: FileFetch<'_> = frame.body()?;
                return self.roots.fetch(&fetch, &mut Via::Cx(cx));
            }
            kind::FILE_TAKEN => {
                let taken: FileTaken<'_> = frame.body()?;
                return self.roots.gives.taken(&taken, &mut Via::Cx(cx));
            }
            kind::FILE_OFFERED => return Ok(()),
            kind::NODE_QUIET => {
                let quiet: NodeQuiet = frame.body()?;
                self.records
                    .resources_mut()
                    .quiet(quiet.session, quiet.quiet_ms, now);
                return Ok(());
            }
            _ => {}
        }
        #[cfg(feature = "slow")]
        if frame.kind() == kind::NODE_REQUEST && self.unanswered.takes(&frame.body()?) {
            return Ok(());
        }
        let mut scratch = std::mem::take(&mut self.scratch);
        let mut through = Through {
            cx,
            scratch: &mut scratch,
            failed: None,
        };
        if frame.kind() == kind::NODE_REQUEST {
            let passed: NodeRequest<'_> = frame.body()?;
            self.request(&Asked::new(&passed), &mut through);
        } else {
            let gone: NodeGone = frame.body()?;
            self.records
                .gone(gone.session, wall().as_millis() as u64, &mut through);
            self.files.gone(gone.session);
            self.roots.gone(gone.session);
            self.forwards.gone(gone.session);
            self.peers.gone(
                gone.session,
                self.records.store_mut(),
                wall().as_millis() as u64,
            );
            self.sinks.gone(gone.session, &mut through);
            let (now, wall_ms) = (self.now_ms(), wall().as_millis() as u64);
            self.workloads.gone(
                gone.session,
                self.records.store_mut(),
                now,
                wall_ms,
                &mut through,
            );
            self.records.publish(&mut through);
            #[cfg(feature = "pull")]
            self.pulling.gone(gone.session);
            let now = self.now_ms();
            self.actions.gone(gone.session, now, &mut through);
            self.pass_ended();
        }
        let failed = through.failed.take();
        self.scratch = scratch;
        failed.map_or(Ok(()), Err)
    }
}
