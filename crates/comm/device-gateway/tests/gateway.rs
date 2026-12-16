//! Tests for `orion-device-gateway`: resource record writes, `NodeBack` re-publishing after
//! node logic restarts, `WeakComm` drop cleanliness, and duplicate-offer suppression.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use orion_device_gateway::DeviceGateway;
use orion_msg_actions::{Register, Registered, Target};
use orion_msg_records::{Changed, Put, RecordEntry, ResourceRecord, ResourceState};
use orion_msg_session::{Hello, NodeBack, Welcome};
use orion_server::mem::{self, MemConnection};
use orion_server::{
    Admits, Checked, Comm, Cx, Delivery, Error, FdSet, Incoming, Limits, Policy, Principal, Roles,
    Security, Service, SessionId, Sessions, What,
};
use orion_types::{ActionName, NodeName, ResourceName};
use orion_wire::{Body, Decode, FrameView, List, encode_body, frame, kind};

fn run<R>(test: impl Future<Output = R>) -> R {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("runtime");
    tokio::task::LocalSet::new().block_on(&runtime, test)
}

#[derive(Default)]
struct PutLog {
    writes: Vec<(String, ResourceState)>,
    provider_session: Option<SessionId>,
}

/// Stand-in for the relay/store that answers `Put` with `Changed` and `Register` with `Registered`.
#[derive(Clone, Default)]
struct FakeNode {
    log: Rc<RefCell<PutLog>>,
}

impl Service for FakeNode {
    fn kinds(&self) -> &'static [u8] {
        &[kind::PUT, kind::ACTION_REGISTER]
    }

    fn asks<'a>(&self, _frame: &FrameView<'a>) -> Result<(What<'a>, Policy), Error> {
        Ok((
            What::Write("records"),
            Policy::new(Admits::ANYONE).without_grant(),
        ))
    }

    fn handle(&mut self, request: Checked<Incoming<'_>>, cx: &mut Cx<'_>) -> Result<(), Error> {
        let incoming = request.into_inner();
        match incoming.kind() {
            kind::PUT => {
                let put: Put<'_> = incoming.body()?;
                let mut log = self.log.borrow_mut();
                log.provider_session = Some(cx.from());
                for entry in put.records.iter() {
                    let entry: RecordEntry<'_> = entry.map_err(|_| Error::Malformed)?;
                    let record =
                        ResourceRecord::decode(entry.value.0).map_err(|_| Error::Malformed)?;
                    log.writes.push((entry.key.to_owned(), record.state));
                }
                cx.reply(&Changed {
                    request_seq: cx.request_seq(),
                    records: List::default(),
                    more: false,
                })
            }
            kind::ACTION_REGISTER => cx.reply(&Registered {
                request_seq: cx.request_seq(),
            }),
            _ => Err(Error::Unsupported),
        }
    }

    fn quiet(&mut self, _session: SessionId, _quiet_ms: u64, _sessions: &mut Sessions) {}
}

async fn send_body<B: Body>(conn: &mut MemConnection, seq: u16, body: &B) {
    let mut out = vec![0_u8; 4096];
    let len = encode_body(body, seq, &mut out).expect("encode");
    conn.send(&out[..len], &[]).await.expect("send");
}

async fn recv_kind(conn: &mut MemConnection, want: u8) {
    let mut buf = vec![0_u8; 4096];
    let mut fds = FdSet::default();
    loop {
        let len = conn
            .recv(&mut buf, &mut fds)
            .await
            .expect("recv")
            .expect("open");
        let view = frame::decode(&buf[..len]).expect("frame");
        if view.kind() == want {
            return;
        }
    }
}

async fn open_device(comm: &Comm, name: &str, action: &str) -> MemConnection {
    let (server, mut client) = mem::pair(
        Principal::Device("link0".parse().expect("dev")),
        Roles::DEVICE.and(Roles::CLIENT),
        64 * 1024,
    );
    comm.attach(server);
    send_body(
        &mut client,
        1,
        &Hello {
            name,
            roles: Roles::DEVICE,
            max_frame: 4096,
            revision: frame::INTERFACE_REVISION,
            level: frame::INTERFACE_LEVEL,
        },
    )
    .await;
    recv_kind(&mut client, Welcome::KIND).await;
    register_action(&mut client, 2, name, action).await;
    client
}

async fn register_action(client: &mut MemConnection, seq: u16, resource: &str, action: &str) {
    let res: ResourceName = resource.parse().expect("res");
    let act: ActionName = action.parse().expect("act");
    send_body(
        client,
        seq,
        &Register {
            name: act,
            target: Target::Resource(res),
            policy: Policy::new(Admits::LOCAL).without_grant(),
            description: "test",
            keep_ms: 0,
        },
    )
    .await;
    recv_kind(client, Registered::KIND).await;
}

#[test]
fn node_back_republishes_all_device_records_and_comm_drops_cleanly() {
    let weak = run(async {
        let node: NodeName = "board".parse().expect("node");
        let comm = Comm::new(node.clone(), Security::Off, None, Limits::default());
        let weak = comm.downgrade();
        let gateway = DeviceGateway::start(&comm, node);
        let store = FakeNode::default();
        comm.add_service(gateway.watch(store.clone()));

        let mut dev = open_device(&comm, "imu-board", "zero").await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            store.log.borrow().writes,
            vec![("imu-board".to_owned(), ResourceState::Ready)]
        );
        // Re-registering the exact same action on the same session must not trigger a spurious Put.
        register_action(&mut dev, 3, "imu-board", "zero").await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(store.log.borrow().writes.len(), 1);

        let provider = store.log.borrow().provider_session.expect("provider");

        // Node logic restarts and Relay sends NODE_BACK to provider sessions: gateway MUST
        // re-publish its device resource records immediately without waiting for device churn.
        comm.with(|sessions, _| {
            sessions
                .send(provider, &NodeBack { attach: 2 }, Delivery::Must)
                .expect("send node_back");
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            store.log.borrow().writes,
            vec![
                ("imu-board".to_owned(), ResourceState::Ready),
                ("imu-board".to_owned(), ResourceState::Ready),
            ],
            "device-gateway must re-write device records after NODE_BACK"
        );

        // Device disconnects -> marked Lost.
        drop(dev);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            store.log.borrow().writes.last().cloned(),
            Some(("imu-board".to_owned(), ResourceState::Lost))
        );

        weak
    });
    // Dropping Comm + LocalSet must release Server without an Rc reference cycle through
    // Server -> Watch -> DeviceGateway -> Comm.
    assert!(
        weak.upgrade().is_none(),
        "Comm leaked via strong Rc reference cycle in DeviceGateway"
    );
}
