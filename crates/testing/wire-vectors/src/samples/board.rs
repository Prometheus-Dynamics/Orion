//! Samples of the board's kinds: its host name, its NT4 gateway, its declared names.

use orion_msg_peers::{
    HostName, HostNameAsk, HostNameSet, MdnsDeclared, MdnsDeclaredReload, Nt4ConfigAsk,
    Nt4ConfigSet, Nt4ConfigState, Nt4Fragment, Nt4FragmentState, Nt4FragmentStatus, Nt4Rule,
    PrecheckLine,
};
use orion_wire::{List, body::encode_fields};

use super::{Sample, decode_like, kind_of};

pub(super) fn samples(out: &mut Vec<Sample>) {
    sample!(out, HostNameSet { name: "left" });
    sample!(
        out,
        HostName {
            request_seq: 9,
            name: "left",
            default: "board-5a1e",
            said: ""
        }
    );
    sample!(out, HostNameAsk {});
    let nt4_pub = [Nt4Rule {
        entry: "tank.level:litres=double@/Tank/level",
    }];
    let nt4_acc = [Nt4Rule {
        entry: "machine.state:enabled=boolean@/Machine/enabled",
    }];
    sample!(
        out,
        Nt4ConfigSet {
            server: "10.0.0.2:5810",
            name: "orion",
            period_ms: 20,
            max_payload: 1024,
            publish: List::new(&nt4_pub),
            accept: List::new(&nt4_acc),
            reset: false,
        }
    );
    sample!(
        out,
        Nt4ConfigState {
            request_seq: 10,
            mode: "client",
            server: "10.0.0.2:5810",
            name: "orion",
            period_ms: 20,
            max_payload: 1024,
            connected: true,
            overridden: true,
            publish: List::new(&nt4_pub),
            accept: List::new(&nt4_acc),
            sent: 1,
            taken: 2,
            expired: 0,
            refused: 0,
            skipped: 3,
            missed: 4,
            fragments: List::new(&[Nt4FragmentStatus {
                owner: "addon-keys",
                state: "active",
                reason: "",
                publish: 1,
                accept: 1,
            }]),
            woken: 5,
            connected_server: "10.0.0.2:5810",
        }
    );
    sample!(out, Nt4ConfigAsk {});
    let frag_pub = [Nt4Rule {
        entry: "*addon-keys.result:json=string@/keys/json",
    }];
    let frag_acc = [Nt4Rule {
        entry: "addon-keys.robot:yaw=double@/keys/yaw",
    }];
    sample!(
        out,
        Nt4Fragment {
            owner: "addon-keys",
            publish: List::new(&frag_pub),
            accept: List::new(&frag_acc),
        }
    );
    sample!(
        out,
        Nt4FragmentState {
            request_seq: 11,
            owner: "addon-keys",
            state: "refused",
            reason: "/keys/yaw is mapped by the board",
        }
    );
    sample!(out, MdnsDeclaredReload {});
    let (said, skipped) = (
        [PrecheckLine { line: "camera" }],
        [PrecheckLine { line: "a.conf" }],
    );
    let (aliases, services) = (List::new(&said), List::new(&said));
    let skipped = List::new(&skipped);
    sample!(
        out,
        MdnsDeclared {
            request_seq: 12,
            aliases,
            services,
            skipped
        }
    );
}
