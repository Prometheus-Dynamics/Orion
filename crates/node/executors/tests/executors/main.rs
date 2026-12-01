//! Workloads on the wire, without a wire: what each message does, to whom.

mod stopped;

use orion_executors::{Board, Everything, RestartConfig, Workloads};
use orion_msg_records::RecordClass;
use orion_msg_workloads::{
    ExecutorAsk, ExecutorInventory, ExecutorKill, ExecutorOffer, ExecutorReport, ExecutorStart,
    ExecutorStop, InventoryItem, OfferedKind, RestartPolicy, WorkloadPut, WorkloadRemove,
    WorkloadState, WorkloadStatus,
};
use orion_reply::{Asked, Out};
use orion_store::{Store, StoreConfig};
use orion_types::{Error, NodeName, WorkloadName};
use orion_wire::body::encode_fields;
use orion_wire::{Body, Bytes, Decode, List, kind};

const OPERATOR: u32 = 10;
const EXECUTOR: u32 = 20;
const OTHER: u32 = 30;
const WALL: u64 = 1_700_000_000_000;

#[derive(Default)]
struct Sent {
    frames: Vec<(u32, u8, Vec<u8>)>,
    scratch: Vec<u8>,
}

impl Out for Sent {
    fn frame(&mut self, session: u32, kind: u8, payload: &[u8], _may_drop: bool) {
        self.frames.push((session, kind, payload.to_vec()));
    }

    fn scratch(&mut self) -> &mut Vec<u8> {
        if self.scratch.is_empty() {
            self.scratch = vec![0; 4096];
        }
        &mut self.scratch
    }
}

fn me() -> NodeName {
    "board".parse().expect("name")
}

fn name(text: &str) -> WorkloadName {
    text.parse().expect("name")
}

struct Bench {
    workloads: Workloads,
    store: Store,
    sent: Sent,
    now: u64,
}

impl Bench {
    fn new() -> Self {
        let store = Store::new(me(), StoreConfig::default());
        Self {
            workloads: Workloads::restored(me(), RestartConfig::default(), &store, &Everything, 0),
            store,
            sent: Sent::default(),
            now: 0,
        }
    }

    fn ask<B: Body>(&mut self, from: u32, body: &B) -> Result<(), Error> {
        let mut payload = vec![0_u8; 4096];
        let len = encode_fields(body, &mut payload).expect("encode");
        let asked = Asked {
            session: from,
            seq: 1,
            kind: B::KIND,
            class: 4,
            uid: 0,
            caller: "",
            payload: &payload[..len],
        };
        self.workloads.request(
            &asked,
            &mut self.store,
            &Everything,
            self.now,
            WALL,
            &mut self.sent,
        )
    }

    fn put(&mut self, from: u32, workload: &str, node: Option<&str>) -> Result<(), Error> {
        self.put_as(from, workload, node, None)
    }

    /// A put that says whether it is stopped, or (`None`) does not.
    fn put_as(
        &mut self,
        from: u32,
        workload: &str,
        node: Option<&str>,
        stopped: Option<bool>,
    ) -> Result<(), Error> {
        self.ask(
            from,
            &WorkloadPut {
                name: name(workload),
                kind: "graph".parse().expect("kind"),
                spec: Bytes(b"spec"),
                files: List::new(&[]),
                node: node.map(|node| node.parse().expect("node")),
                labels: List::new(&[]),
                cpus: Bytes(&[0b11]),
                restart: RestartPolicy::Always,
                based_on: None,
                stopped,
            },
        )
    }

    /// An executor for `graph` offers and says what it has.
    fn executor(&mut self, session: u32, has: &[(&str, WorkloadState)]) -> Result<(), Error> {
        let kinds = [OfferedKind {
            kind: "graph".parse().expect("kind"),
        }];
        self.ask(
            session,
            &ExecutorOffer {
                kinds: List::new(&kinds),
            },
        )?;
        let items: Vec<InventoryItem<'_>> = has
            .iter()
            .map(|(workload, state)| InventoryItem {
                name: name(workload),
                state: *state,
                detail: "",
            })
            .collect();
        self.ask(
            session,
            &ExecutorInventory {
                workloads: List::new(&items),
            },
        )
    }

    fn report(&mut self, from: u32, workload: &str, state: WorkloadState) -> Result<(), Error> {
        self.ask(
            from,
            &ExecutorReport {
                name: name(workload),
                state,
                detail: "",
            },
        )
    }

    /// What was sent of `kind`, to whom, in order, taken out of what was sent.
    fn took(&mut self, kind: u8) -> Vec<(u32, Vec<u8>)> {
        let (these, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.sent.frames)
            .into_iter()
            .partition(|(_, sent, _)| *sent == kind);
        self.sent.frames = rest;
        these
            .into_iter()
            .map(|(to, _, payload)| (to, payload))
            .collect()
    }

    /// The states `session` was told of a workload, in order.
    fn told(&mut self, session: u32) -> Vec<WorkloadState> {
        self.took(kind::WORKLOAD_STATUS)
            .into_iter()
            .filter(|(to, _)| *to == session)
            .map(|(_, payload)| WorkloadStatus::decode(&payload).expect("status").state)
            .collect()
    }

    fn kept(&self) -> usize {
        self.store.list(RecordClass::Workload, "").count()
    }
}

#[test]
fn a_put_is_kept_started_and_told() {
    let mut bench = Bench::new();
    bench.put(OPERATOR, "a", None).expect("put");
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Pending]);
    assert_eq!(bench.kept(), 1);
    assert!(bench.took(kind::EXECUTOR_START).is_empty());

    // An executor offers the kind and is asked what it has. When it has said, the workload
    // is started on it, with its kind, spec and CPUs.
    bench.executor(EXECUTOR, &[]).expect("executor");
    let asked = bench.took(kind::EXECUTOR_ASK);
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].0, EXECUTOR);
    assert_eq!(ExecutorAsk::decode(&asked[0].1).expect("ask").kinds, 1);
    let started = bench.took(kind::EXECUTOR_START);
    assert_eq!(started.len(), 1);
    let start = ExecutorStart::decode(&started[0].1).expect("start");
    assert_eq!(started[0].0, EXECUTOR);
    assert_eq!((start.name, start.kind.as_str()), (name("a"), "graph"));
    assert_eq!((start.spec.0, start.cpus.0), (&b"spec"[..], &[0b11][..]));
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Starting]);

    bench
        .report(EXECUTOR, "a", WorkloadState::Running)
        .expect("report");
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Running]);
    // Put again as it is: nothing changes, and the asker hears where it is.
    bench.put(OTHER, "a", None).expect("put");
    assert_eq!(bench.told(OTHER), [WorkloadState::Running]);
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
    // From now on both are told.
    bench
        .report(EXECUTOR, "a", WorkloadState::Stopping)
        .expect("report");
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Stopping]);
}

#[test]
fn a_remove_stops_it_and_the_record_goes_when_the_run_has() {
    let mut bench = Bench::new();
    bench.executor(EXECUTOR, &[]).expect("executor");
    bench.put(OPERATOR, "a", None).expect("put");
    bench
        .report(EXECUTOR, "a", WorkloadState::Running)
        .expect("report");
    bench.sent.frames.clear();

    bench
        .ask(
            OTHER,
            &WorkloadRemove {
                name: name("a"),
                force: false,
                based_on: None,
            },
        )
        .expect("remove");
    let stopped = bench.took(kind::EXECUTOR_STOP);
    assert_eq!(stopped.len(), 1);
    assert_eq!(
        ExecutorStop::decode(&stopped[0].1).expect("stop").name,
        name("a")
    );
    assert_eq!(bench.told(OTHER), [WorkloadState::Stopping]);
    assert_eq!(bench.kept(), 1, "the record stays");
    bench
        .report(EXECUTOR, "a", WorkloadState::Gone)
        .expect("report");
    assert_eq!(bench.kept(), 0);
    // Whoever removed it hears that it is gone, and so does whoever put it.
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Gone]);
    bench.sent.frames.clear();
    assert_eq!(
        bench.ask(
            OTHER,
            &WorkloadRemove {
                name: name("a"),
                force: false,
                based_on: None,
            }
        ),
        Err(Error::NotFound)
    );
}

#[test]
fn a_forced_remove_drops_the_record_and_has_the_run_killed() {
    let mut bench = Bench::new();
    bench.executor(EXECUTOR, &[]).expect("executor");
    bench.put(OPERATOR, "a", None).expect("put");
    bench
        .report(EXECUTOR, "a", WorkloadState::Running)
        .expect("report");
    bench.sent.frames.clear();
    bench
        .ask(
            OPERATOR,
            &WorkloadRemove {
                name: name("a"),
                force: true,
                based_on: None,
            },
        )
        .expect("remove");
    let killed = bench.took(kind::EXECUTOR_KILL);
    assert_eq!(killed.len(), 1);
    assert_eq!(
        ExecutorKill::decode(&killed[0].1).expect("kill").name,
        name("a")
    );
    assert_eq!(bench.kept(), 0);
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Gone]);
}

#[test]
fn what_an_executor_has_is_adopted_and_what_orion_does_not_want_is_stopped() {
    let mut bench = Bench::new();
    bench.put(OPERATOR, "wanted", None).expect("put");
    bench.sent.frames.clear();
    bench
        .executor(
            EXECUTOR,
            &[
                ("wanted", WorkloadState::Running),
                ("stray", WorkloadState::Running),
            ],
        )
        .expect("executor");
    assert!(
        bench.took(kind::EXECUTOR_START).is_empty(),
        "not started twice"
    );
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Running]);
    let stopped = bench.took(kind::EXECUTOR_STOP);
    assert_eq!(stopped.len(), 1);
    assert_eq!(
        ExecutorStop::decode(&stopped[0].1).expect("stop").name,
        name("stray")
    );
    // A report of something Orion does not want is answered the same way.
    bench
        .report(EXECUTOR, "another", WorkloadState::Running)
        .expect("report");
    assert_eq!(bench.took(kind::EXECUTOR_STOP).len(), 1);
}

#[test]
fn a_kind_has_one_executor_and_only_it_speaks_for_its_workloads() {
    let mut bench = Bench::new();
    bench.executor(EXECUTOR, &[]).expect("executor");
    assert_eq!(bench.executor(OTHER, &[]), Err(Error::AlreadyExists));
    bench.put(OPERATOR, "a", None).expect("put");
    // A program that is no executor cannot report or say what it has.
    assert_eq!(
        bench.report(OTHER, "a", WorkloadState::Running),
        Err(Error::Denied)
    );
    assert_eq!(
        bench.ask(
            OTHER,
            &ExecutorInventory {
                workloads: List::new(&[])
            }
        ),
        Err(Error::Denied)
    );
    assert_eq!(bench.workloads.executors(), 1);
    // The executor goes: its kind is free, and its run is lost.
    bench.sent.frames.clear();
    bench
        .workloads
        .gone(EXECUTOR, &mut bench.store, bench.now, WALL, &mut bench.sent);
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Lost]);
    bench.executor(OTHER, &[]).expect("the kind is free");
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Starting]);
}

#[test]
fn a_workload_for_another_node_is_kept_and_not_run_here() {
    let mut bench = Bench::new();
    bench.executor(EXECUTOR, &[]).expect("executor");
    bench.sent.frames.clear();
    bench
        .put(OPERATOR, "elsewhere", Some("other"))
        .expect("put");
    assert_eq!(bench.kept(), 1);
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
    let told = bench.took(kind::WORKLOAD_STATUS);
    let status = WorkloadStatus::decode(&told[0].1).expect("status");
    assert_eq!(status.state, WorkloadState::Pending);
    assert_eq!(status.detail, "it is for node other");
    assert!(bench.workloads.tracker().is_empty());
    // Named for this node, it runs here.
    bench.put(OPERATOR, "here", Some("board")).expect("put");
    assert_eq!(bench.took(kind::EXECUTOR_START).len(), 1);
    // Moved to another node, what ran here is stopped.
    bench
        .report(EXECUTOR, "here", WorkloadState::Running)
        .expect("report");
    bench.put(OPERATOR, "here", Some("other")).expect("put");
    assert_eq!(bench.took(kind::EXECUTOR_STOP).len(), 1);
    // Its record can be removed from here.
    bench
        .ask(
            OPERATOR,
            &WorkloadRemove {
                name: name("elsewhere"),
                force: false,
                based_on: None,
            },
        )
        .expect("remove");
}

#[test]
fn what_should_run_is_known_again_after_a_restart() {
    let mut bench = Bench::new();
    bench.put(OPERATOR, "a", None).expect("put");
    bench
        .put(OPERATOR, "elsewhere", Some("other"))
        .expect("put");
    // Node logic starts again over the same store.
    let mut again =
        Workloads::restored(me(), RestartConfig::default(), &bench.store, &Everything, 0);
    assert_eq!(again.tracker().len(), 1);
    assert_eq!(
        again.tracker().get(&name("a")).expect("a").state,
        WorkloadState::Pending
    );
    // The executor that was there all along says what it has: the run is adopted.
    let mut sent = Sent::default();
    let mut ask = |workloads: &mut Workloads, store: &mut Store, kind: u8, payload: &[u8]| {
        let asked = Asked {
            session: EXECUTOR,
            seq: 1,
            kind,
            class: 4,
            uid: 0,
            caller: "",
            payload,
        };
        workloads.request(&asked, store, &Everything, 0, WALL, &mut sent)
    };
    let kinds = [OfferedKind {
        kind: "graph".parse().expect("kind"),
    }];
    let mut payload = vec![0_u8; 256];
    let len = encode_fields(
        &ExecutorOffer {
            kinds: List::new(&kinds),
        },
        &mut payload,
    )
    .expect("e");
    ask(
        &mut again,
        &mut bench.store,
        kind::EXECUTOR_OFFER,
        &payload[..len],
    )
    .expect("offer");
    let items = [InventoryItem {
        name: name("a"),
        state: WorkloadState::Running,
        detail: "",
    }];
    let len = encode_fields(
        &ExecutorInventory {
            workloads: List::new(&items),
        },
        &mut payload,
    )
    .expect("e");
    ask(
        &mut again,
        &mut bench.store,
        kind::EXECUTOR_INVENTORY,
        &payload[..len],
    )
    .expect("has");
    assert_eq!(
        again.tracker().get(&name("a")).expect("a").state,
        WorkloadState::Running
    );
    assert!(
        sent.frames
            .iter()
            .all(|(_, sent, _)| *sent != kind::EXECUTOR_START),
        "it was not started again"
    );
    again.forget_sessions(0);
    assert_eq!(
        again.tracker().get(&name("a")).expect("a").state,
        WorkloadState::Lost
    );
}

/// A board with the files it is given.
struct Shelf(Vec<(&'static str, [u8; 32])>);

impl Board for Shelf {
    fn has(&self, name: &str, digest: &[u8; 32]) -> bool {
        self.0
            .iter()
            .any(|(has, sum)| *has == name && sum == digest)
    }
}

#[test]
fn a_workload_waits_for_its_files_and_says_which() {
    use orion_msg_workloads::NeededFile;
    let mut bench = Bench::new();
    bench.executor(EXECUTOR, &[]).expect("executor");
    bench.sent.frames.clear();
    let files = [
        NeededFile {
            name: "models/detector.bin".parse().expect("file"),
            digest: [1; 32],
        },
        NeededFile {
            name: "models/labels.txt".parse().expect("file"),
            digest: [2; 32],
        },
    ];
    let put = WorkloadPut {
        name: name("detector"),
        kind: "graph".parse().expect("kind"),
        spec: Bytes(b"spec"),
        files: List::new(&files),
        node: None,
        labels: List::new(&[]),
        cpus: Bytes(&[]),
        restart: RestartPolicy::Always,
        based_on: None,
        stopped: None,
    };
    let mut payload = vec![0_u8; 1024];
    let len = encode_fields(&put, &mut payload).expect("encode");
    let asked = Asked {
        session: OPERATOR,
        seq: 1,
        kind: kind::WORKLOAD_PUT,
        class: 4,
        uid: 0,
        caller: "",
        payload: &payload[..len],
    };
    // Neither file is there: it is not started, and says what it waits for.
    let empty = Shelf(Vec::new());
    bench
        .workloads
        .request(&asked, &mut bench.store, &empty, 0, WALL, &mut bench.sent)
        .expect("put");
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
    let told = bench.took(kind::WORKLOAD_STATUS);
    let status = WorkloadStatus::decode(&told.last().expect("told").1).expect("status");
    assert_eq!(status.state, WorkloadState::Pending);
    assert_eq!(
        status.detail,
        "waiting for file models/detector.bin and 1 more"
    );

    // One arrives, and one with the right name and the wrong contents: still waiting.
    let partly = Shelf(vec![
        ("models/detector.bin", [1; 32]),
        ("models/labels.txt", [9; 32]),
    ]);
    bench
        .workloads
        .review(&partly, &mut bench.store, WALL, &mut bench.sent);
    assert!(bench.took(kind::EXECUTOR_START).is_empty());
    let told = bench.took(kind::WORKLOAD_STATUS);
    let status = WorkloadStatus::decode(&told.last().expect("told").1).expect("status");
    assert_eq!(status.detail, "waiting for file models/labels.txt");

    // Both are there: it starts, without being asked again.
    let whole = Shelf(vec![
        ("models/detector.bin", [1; 32]),
        ("models/labels.txt", [2; 32]),
    ]);
    bench
        .workloads
        .review(&whole, &mut bench.store, WALL, &mut bench.sent);
    assert_eq!(bench.took(kind::EXECUTOR_START).len(), 1);
    assert_eq!(bench.told(OPERATOR), [WorkloadState::Starting]);
    // Looked at again, nothing more happens.
    bench
        .workloads
        .review(&whole, &mut bench.store, WALL, &mut bench.sent);
    assert!(bench.sent.frames.is_empty());

    // A file that goes away does not stop what runs; it holds the next start.
    bench
        .report(EXECUTOR, "detector", WorkloadState::Running)
        .expect("report");
    bench
        .workloads
        .review(&empty, &mut bench.store, WALL, &mut bench.sent);
    assert!(bench.took(kind::EXECUTOR_STOP).is_empty());
    bench.sent.frames.clear();

    // After a restart of node logic it is held again until its files are looked at.
    let again = Workloads::restored(me(), RestartConfig::default(), &bench.store, &empty, 0);
    assert_eq!(
        again.tracker().held(&name("detector")),
        Some("waiting for file models/detector.bin and 1 more")
    );
}

/// A put of the workload `detector` with `spec`, based on `based_on`.
fn based(spec: &'static [u8], based_on: Option<orion_types::HlcTimestamp>) -> WorkloadPut<'static> {
    WorkloadPut {
        name: name("detector"),
        kind: "graph".parse().expect("kind"),
        spec: Bytes(spec),
        files: List::new(&[]),
        node: Some(me()),
        labels: List::new(&[]),
        cpus: Bytes(&[]),
        restart: RestartPolicy::Always,
        based_on,
        stopped: None,
    }
}

#[test]
fn a_write_based_on_a_stamp_is_made_only_if_the_record_still_has_it() {
    use orion_types::HlcTimestamp;
    let mut bench = Bench::new();
    let stamp = |bench: &Bench| {
        bench
            .store
            .get(RecordClass::Workload, "detector")
            .map(|version| version.stamp)
    };
    let spec = |bench: &Bench| {
        let version = bench.store.get(RecordClass::Workload, "detector")?;
        let put = WorkloadPut::decode(&version.value).expect("a workload");
        // What a write was based on is not kept: the record is what should run.
        assert_eq!(put.based_on, None);
        Some(put.spec.0.to_vec())
    };

    // Based on a stamp where there is none: refused, in words, and nothing made.
    let old = HlcTimestamp::new(5, 0, 1);
    assert_eq!(
        bench.ask(OPERATOR, &based(b"a", Some(old))),
        Err(Error::Stale)
    );
    assert_eq!(
        bench.workloads.take_said().as_deref(),
        Some("detector is not there: this write was based on one written at 5 ms")
    );
    assert_eq!(stamp(&bench), None);

    // To make it, where there is none: made. The asker is told the stamp it now has.
    bench
        .ask(OPERATOR, &based(b"a", Some(HlcTimestamp::ZERO)))
        .expect("made");
    let made = stamp(&bench).expect("a record");
    let told: Vec<HlcTimestamp> = bench
        .took(kind::WORKLOAD_STATUS)
        .into_iter()
        .map(|(_, payload)| WorkloadStatus::decode(&payload).expect("status").stamp)
        .collect();
    assert!(
        !told.is_empty() && told.iter().all(|stamp| *stamp == made),
        "{told:?}"
    );

    // To make it again: refused, and what is there stays.
    assert_eq!(
        bench.ask(OTHER, &based(b"b", Some(HlcTimestamp::ZERO))),
        Err(Error::Stale)
    );
    let said = bench.workloads.take_said().expect("words");
    assert!(
        said.starts_with("detector is there already, written at "),
        "{said}"
    );
    assert_eq!(spec(&bench).as_deref(), Some(&b"a"[..]));

    // Based on the stamp it has: written. Based on that stamp again: refused.
    bench.now += 5;
    bench
        .ask(OPERATOR, &based(b"b", Some(made)))
        .expect("written");
    let edited = stamp(&bench).expect("a record");
    assert!(edited > made);
    assert_eq!(
        bench.ask(OTHER, &based(b"c", Some(made))),
        Err(Error::Stale)
    );
    let said = bench.workloads.take_said().expect("words");
    assert!(said.starts_with("detector was written at "), "{said}");
    assert_eq!(spec(&bench).as_deref(), Some(&b"b"[..]));

    // A remove based on the old stamp is refused; one based on what is there is made.
    let remove = |based_on| WorkloadRemove {
        name: name("detector"),
        force: true,
        based_on,
    };
    assert_eq!(bench.ask(OTHER, &remove(Some(made))), Err(Error::Stale));
    assert_eq!(spec(&bench).as_deref(), Some(&b"b"[..]));
    bench.ask(OTHER, &remove(Some(edited))).expect("removed");

    // Based on nothing: written whatever is there, as before, and the record is the bytes
    // that were sent.
    bench.ask(OPERATOR, &based(b"d", None)).expect("written");
    bench.ask(OTHER, &based(b"e", None)).expect("written");
    assert_eq!(spec(&bench).as_deref(), Some(&b"e"[..]));
}
