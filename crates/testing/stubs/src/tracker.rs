//! A workload tracker: what should run, handed to an executor that offered the kind, and
//! where each run is as the executor reports it.

use orion_msg_workloads::{
    ExecutorInventory, ExecutorKill, ExecutorOffer, ExecutorReport, ExecutorStart, ExecutorStop,
    WorkloadPut, WorkloadRemove, WorkloadState, WorkloadStatus,
};
use orion_server::{
    Admits, Checked, Cx, Delivery, Error, Incoming, Policy, Service, SessionId, Sessions, What,
};
use orion_types::{NodeName, WorkloadKind, WorkloadName};
use orion_wire::{Bytes, FrameView, kind};

#[derive(Debug)]
struct Tracked {
    name: WorkloadName,
    state: WorkloadState,
    detail: String,
    /// Who asked about it, and is told when it changes.
    asked: Vec<SessionId>,
    executor: Option<SessionId>,
    /// What to start, kept while no executor offers its kind.
    waiting: Option<Waiting>,
}

/// A put no executor took yet: started when one offers its kind.
#[derive(Debug)]
struct Waiting {
    kind: WorkloadKind,
    spec: Vec<u8>,
    cpus: Vec<u8>,
}

/// The tracker.
#[derive(Debug)]
pub struct Tracker {
    node: NodeName,
    executors: Vec<(SessionId, Vec<String>)>,
    workloads: Vec<Tracked>,
}

impl Tracker {
    /// A tracker on `node`.
    #[must_use]
    pub const fn new(node: NodeName) -> Self {
        Self {
            node,
            executors: Vec::new(),
            workloads: Vec::new(),
        }
    }

    fn tell(&self, sessions: &mut Sessions, tracked: &Tracked) {
        let status = WorkloadStatus {
            name: tracked.name.clone(),
            state: tracked.state,
            node: Some(self.node.clone()),
            detail: &tracked.detail,
            stamp: orion_types::HlcTimestamp::ZERO,
        };
        for session in &tracked.asked {
            let _ = sessions.send(*session, &status, Delivery::Must);
        }
    }

    fn set(
        &mut self,
        sessions: &mut Sessions,
        name: &WorkloadName,
        state: WorkloadState,
        detail: &str,
    ) {
        if let Some(at) = self
            .workloads
            .iter()
            .position(|tracked| tracked.name == *name)
        {
            self.workloads[at].state = state;
            self.workloads[at].detail = detail.to_owned();
            self.tell(sessions, &self.workloads[at]);
            if state == WorkloadState::Gone {
                self.workloads.remove(at);
            }
        }
    }
}

impl Tracker {
    /// Hands executor `from` each put still waiting for a kind it now offers.
    fn start_waiting(&mut self, from: SessionId, sessions: &mut Sessions) -> Result<(), Error> {
        let Some((_, kinds)) = self.executors.iter().find(|(session, _)| *session == from) else {
            return Ok(());
        };
        for tracked in &mut self.workloads {
            let offered = tracked
                .waiting
                .as_ref()
                .is_some_and(|waiting| kinds.iter().any(|kind| kind == waiting.kind.as_str()));
            if let (true, Some(waiting)) = (offered, tracked.waiting.take()) {
                tracked.executor = Some(from);
                tracked.detail.clear();
                sessions.send(
                    from,
                    &ExecutorStart {
                        name: tracked.name.clone(),
                        kind: waiting.kind,
                        spec: Bytes(&waiting.spec),
                        cpus: Bytes(&waiting.cpus),
                    },
                    Delivery::Must,
                )?;
            }
        }
        Ok(())
    }
}

impl Service for Tracker {
    fn kinds(&self) -> &'static [u8] {
        &[
            kind::WORKLOAD_PUT,
            kind::WORKLOAD_REMOVE,
            kind::EXECUTOR_OFFER,
            kind::EXECUTOR_REPORT,
            kind::EXECUTOR_INVENTORY,
        ]
    }

    fn asks<'a>(&self, _frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        Ok((
            What::Write("workloads"),
            Policy::new(Admits::ANYONE).without_grant(),
        ))
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let incoming = request.get();
        let from = cx.from();
        match incoming.kind() {
            kind::WORKLOAD_PUT => {
                let put: WorkloadPut<'_> = incoming.body()?;
                // Put again while an executor has it: nothing changes, and the asker hears
                // where it is, as node logic does.
                if let Some(tracked) = self
                    .workloads
                    .iter_mut()
                    .find(|tracked| tracked.name == put.name && tracked.executor.is_some())
                {
                    if !tracked.asked.contains(&from) {
                        tracked.asked.push(from);
                    }
                    let status = WorkloadStatus {
                        name: tracked.name.clone(),
                        state: tracked.state,
                        node: Some(self.node.clone()),
                        detail: &tracked.detail,
                        stamp: orion_types::HlcTimestamp::ZERO,
                    };
                    cx.sessions().send(from, &status, Delivery::Must)?;
                    return Ok(());
                }
                let executor = self
                    .executors
                    .iter()
                    .find(|(_, kinds)| kinds.iter().any(|kind| kind == put.kind.as_str()))
                    .map(|(session, _)| *session);
                self.workloads.retain(|tracked| tracked.name != put.name);
                self.workloads.push(Tracked {
                    name: put.name.clone(),
                    state: WorkloadState::Pending,
                    detail: if executor.is_some() {
                        String::new()
                    } else {
                        "no executor runs this kind".into()
                    },
                    asked: vec![from],
                    executor,
                    waiting: executor.is_none().then(|| Waiting {
                        kind: put.kind.clone(),
                        spec: put.spec.0.to_vec(),
                        cpus: put.cpus.0.to_vec(),
                    }),
                });
                let sessions = cx.sessions();
                if let Some(tracked) = self.workloads.last() {
                    self.tell(sessions, tracked);
                }
                if let Some(executor) = executor {
                    sessions.send(
                        executor,
                        &ExecutorStart {
                            name: put.name.clone(),
                            kind: put.kind.clone(),
                            spec: put.spec,
                            cpus: Bytes(put.cpus.0),
                        },
                        Delivery::Must,
                    )?;
                }
                Ok(())
            }
            kind::WORKLOAD_REMOVE => {
                let remove: WorkloadRemove = incoming.body()?;
                let tracked = self
                    .workloads
                    .iter_mut()
                    .find(|tracked| tracked.name == remove.name)
                    .ok_or(Error::NotFound)?;
                if !tracked.asked.contains(&from) {
                    tracked.asked.push(from);
                }
                let executor = tracked.executor;
                let sessions = cx.sessions();
                match executor {
                    Some(executor) if remove.force => {
                        sessions.send(
                            executor,
                            &ExecutorKill {
                                name: remove.name.clone(),
                            },
                            Delivery::Must,
                        )?;
                        // Forced: the record goes whether or not the run is confirmed gone.
                        self.set(
                            sessions,
                            &remove.name,
                            WorkloadState::Gone,
                            "removed by force",
                        );
                    }
                    Some(executor) => {
                        sessions.send(
                            executor,
                            &ExecutorStop {
                                name: remove.name.clone(),
                            },
                            Delivery::Must,
                        )?;
                        self.set(sessions, &remove.name, WorkloadState::Stopping, "");
                    }
                    None => self.set(sessions, &remove.name, WorkloadState::Gone, ""),
                }
                Ok(())
            }
            kind::EXECUTOR_OFFER => {
                let offer: ExecutorOffer<'_> = incoming.body()?;
                self.executors.retain(|(session, _)| *session != from);
                self.executors.push((
                    from,
                    offer
                        .kinds
                        .iter()
                        .flatten()
                        .map(|offered| offered.kind.to_string())
                        .collect(),
                ));
                self.start_waiting(from, cx.sessions())
            }
            kind::EXECUTOR_INVENTORY => {
                // Runs the executor already has are taken back by name.
                let inventory: ExecutorInventory<'_> = incoming.body()?;
                let sessions = cx.sessions();
                for item in inventory.workloads.iter().flatten() {
                    if !self
                        .workloads
                        .iter()
                        .any(|tracked| tracked.name == item.name)
                    {
                        self.workloads.push(Tracked {
                            name: item.name.clone(),
                            state: item.state,
                            detail: String::new(),
                            asked: Vec::new(),
                            executor: Some(from),
                            waiting: None,
                        });
                    }
                    self.set(sessions, &item.name, item.state, "");
                }
                Ok(())
            }
            _ => {
                let report: ExecutorReport<'_> = incoming.body()?;
                self.set(cx.sessions(), &report.name, report.state, report.detail);
                Ok(())
            }
        }
    }

    fn closed(&mut self, session: SessionId, sessions: &mut Sessions) {
        self.executors.retain(|(executor, _)| *executor != session);
        let lost: Vec<WorkloadName> = self
            .workloads
            .iter_mut()
            .filter(|tracked| tracked.executor == Some(session))
            .map(|tracked| {
                tracked.executor = None;
                tracked.name.clone()
            })
            .collect();
        for tracked in &mut self.workloads {
            tracked.asked.retain(|asked| *asked != session);
        }
        for name in lost {
            self.set(
                sessions,
                &name,
                WorkloadState::Lost,
                "its executor went away",
            );
        }
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}
