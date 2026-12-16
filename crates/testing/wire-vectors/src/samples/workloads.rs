//! Samples of the workloads' kinds.

use orion_msg_workloads::{
    ExecutorAsk, ExecutorInventory, ExecutorKill, ExecutorOffer, ExecutorReport, ExecutorStart,
    ExecutorStop, InventoryItem, NeededFile, OfferedKind, RequiredLabel, RestartPolicy,
    WorkloadPut, WorkloadRemove, WorkloadState, WorkloadStatus,
};
use orion_wire::{Bytes, List, body::encode_fields};

use super::{DIGEST, Sample, decode_like, file, kind_of, node, work_kind, workload};

pub(super) fn samples(out: &mut Vec<Sample>) {
    let needed = [NeededFile {
        name: file(),
        digest: DIGEST,
    }];
    let labels = [RequiredLabel {
        key: "zone",
        value: "a",
    }];
    sample!(
        out,
        WorkloadPut {
            name: workload("vision"),
            kind: work_kind(),
            spec: Bytes(b"spec"),
            files: List::new(&needed),
            node: Some(node("left")),
            labels: List::new(&labels),
            cpus: Bytes(&[0b0100]),
            restart: RestartPolicy::OnFailure,
            based_on: None,
            stopped: Some(true),
        }
    );
    sample!(
        out,
        WorkloadRemove {
            name: workload("vision"),
            force: true,
            based_on: None,
        }
    );
    sample!(
        out,
        WorkloadStatus {
            name: workload("vision"),
            state: WorkloadState::Running,
            node: None,
            detail: "ok",
            stamp: orion_types::HlcTimestamp::ZERO,
        }
    );
    let kinds = [OfferedKind { kind: work_kind() }];
    sample!(
        out,
        ExecutorOffer {
            kinds: List::new(&kinds)
        }
    );
    sample!(
        out,
        ExecutorStart {
            name: workload("vision"),
            kind: work_kind(),
            spec: Bytes(b"spec"),
            cpus: Bytes(&[])
        }
    );
    sample!(
        out,
        ExecutorStop {
            name: workload("vision")
        }
    );
    sample!(
        out,
        ExecutorKill {
            name: workload("vision")
        }
    );
    sample!(
        out,
        ExecutorReport {
            name: workload("vision"),
            state: WorkloadState::Failed,
            detail: "exit 1"
        }
    );
    let items = [InventoryItem {
        name: workload("vision"),
        state: WorkloadState::Lost,
        detail: "",
    }];
    sample!(
        out,
        ExecutorInventory {
            workloads: List::new(&items)
        }
    );
    sample!(out, ExecutorAsk { kinds: 1 });
}
