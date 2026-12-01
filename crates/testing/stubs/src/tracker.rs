//! The workloads of the test board: node logic's own (`orion_executors::Workloads`), over a
//! store of their own, every file taken as there. What should run is handed to an executor
//! that offered its kind, and where each run is is told as the executor reports it, exactly as
//! on a board: this is not a copy that can say otherwise.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use orion_executors::{Everything, RestartConfig, Workloads};
use orion_msg_records::RecordClass;
use orion_msg_workloads::WorkloadStatus;
use orion_reply::{Asked, Out};
use orion_server::{
    Admits, Checked, Cx, Error, Incoming, Policy, Service, SessionId, Sessions, What,
};
use orion_store::{Store, StoreConfig};
use orion_types::{HlcTimestamp, NodeName};
use orion_wire::body::encode_fields;
use orion_wire::{Decode, FrameView, kind};

use crate::router::{ROOM, Through};

/// The first level whose workload statuses carry their record's stamp.
const STAMPED: u16 = 7;

/// What node logic sends, sent as a board of `level` does: below level 7 a status carries no
/// stamp, which a client reads as zero.
struct Spoken<'a> {
    through: Through<'a>,
    level: u16,
}

impl Out for Spoken<'_> {
    fn frame(&mut self, session: u32, kind: u8, payload: &[u8], may_drop: bool) {
        if kind == kind::WORKLOAD_STATUS
            && self.level < STAMPED
            && let Ok(mut status) = WorkloadStatus::decode(payload)
        {
            status.stamp = HlcTimestamp::ZERO;
            let mut older = vec![0; payload.len()];
            if let Ok(len) = encode_fields(&status, &mut older) {
                self.through.frame(session, kind, &older[..len], may_drop);
            }
            return;
        }
        self.through.frame(session, kind, payload, may_drop);
    }

    fn scratch(&mut self) -> &mut Vec<u8> {
        self.through.scratch()
    }
}

struct Inner {
    level: u16,
    workloads: Workloads,
    store: Store,
    started: Instant,
    scratch: Vec<u8>,
}

impl Inner {
    fn clock(&self) -> (u64, u64) {
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);
        (self.started.elapsed().as_millis() as u64, wall)
    }

    /// Places what waits for it, as node logic does after each turn.
    fn place(&mut self, sessions: &mut Sessions) {
        let (now, wall) = self.clock();
        if self.workloads.place_due()
            || self
                .workloads
                .placement_deadline()
                .is_some_and(|due| due <= now)
        {
            let Self {
                workloads,
                store,
                scratch,
                level,
                ..
            } = self;
            workloads.place(
                store,
                &Everything,
                now,
                wall,
                &mut Spoken {
                    through: Through { sessions, scratch },
                    level: *level,
                },
            );
        }
    }
}

/// The tracker: node logic's workloads, shared by the service and whoever ticks it.
#[derive(Clone)]
pub struct Tracker(Rc<RefCell<Inner>>);

impl std::fmt::Debug for Tracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.0.borrow();
        write!(
            f,
            "Tracker({} tracked, {} executors)",
            inner.workloads.tracker().len(),
            inner.workloads.executors()
        )
    }
}

impl Tracker {
    /// The workloads of `node`, a board of `level`, none yet.
    #[must_use]
    pub fn new(node: NodeName, level: u16) -> Self {
        let store = Store::new(node.clone(), StoreConfig::default());
        let workloads = Workloads::restored(node, RestartConfig::default(), &store, &Everything, 0);
        Self(Rc::new(RefCell::new(Inner {
            level,
            workloads,
            store,
            started: Instant::now(),
            scratch: vec![0; ROOM],
        })))
    }

    /// The workload records whose names start with `prefix`: name, stamp and value.
    #[must_use]
    pub fn records(&self, prefix: &str) -> Vec<(String, HlcTimestamp, Vec<u8>)> {
        self.0
            .borrow()
            .store
            .list(RecordClass::Workload, prefix)
            .map(|record| (record.key, record.version.stamp, record.version.value))
            .collect()
    }

    /// Lets time pass: what is due to start again starts, and what waited for placement is
    /// placed.
    pub fn tick(&self, sessions: &mut Sessions) {
        let mut inner = self.0.borrow_mut();
        let (now, wall) = inner.clock();
        if inner
            .workloads
            .next_deadline()
            .is_some_and(|due| due <= now)
        {
            let Inner {
                workloads,
                store,
                scratch,
                level,
                ..
            } = &mut *inner;
            workloads.tick(
                store,
                now,
                wall,
                &mut Spoken {
                    through: Through { sessions, scratch },
                    level: *level,
                },
            );
        }
        inner.place(sessions);
    }
}

impl Service for Tracker {
    fn kinds(&self) -> &'static [u8] {
        Workloads::KINDS
    }

    fn asks<'a>(&self, _frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        Ok((
            What::Write("workloads"),
            Policy::new(Admits::ANYONE).without_grant(),
        ))
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let incoming = request.get();
        let asked = Asked {
            session: cx.from().0,
            seq: cx.request_seq(),
            kind: incoming.kind(),
            class: 0,
            uid: 0,
            caller: "",
            payload: incoming.frame().payload(),
        };
        let mut inner = self.0.borrow_mut();
        let (now, wall) = inner.clock();
        let answered = {
            let Inner {
                workloads,
                store,
                scratch,
                level,
                ..
            } = &mut *inner;
            let sessions = cx.sessions();
            workloads.request(
                &asked,
                store,
                &Everything,
                now,
                wall,
                &mut Spoken {
                    through: Through { sessions, scratch },
                    level: *level,
                },
            )
        };
        inner.place(cx.sessions());
        match answered {
            Err(error) => match inner.workloads.take_said() {
                Some(words) => cx.refuse(error, &words),
                None => Err(error),
            },
            Ok(()) => Ok(()),
        }
    }

    fn closed(&mut self, session: SessionId, sessions: &mut Sessions) {
        let mut inner = self.0.borrow_mut();
        let (now, wall) = inner.clock();
        {
            let Inner {
                workloads,
                store,
                scratch,
                level,
                ..
            } = &mut *inner;
            workloads.gone(
                session.0,
                store,
                now,
                wall,
                &mut Spoken {
                    through: Through { sessions, scratch },
                    level: *level,
                },
            );
        }
        inner.place(sessions);
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}
