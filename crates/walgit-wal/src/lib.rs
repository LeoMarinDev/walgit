//! WAL: index (`manifest.pb`), immutable entries, linearizable publish via CAS,
//! catch-up/materialize of local repos, ref snapshots. See AGENTS.md §2 and AGENTS.md §2.

mod absent;
mod base_rebuild;
mod checkpoint;
mod classification;
mod closure;
mod content_delete;
mod error;
mod expiry;
mod handle;
mod index_cache;
pub mod lockwait;
mod log_reader;
pub mod progress;
mod publish;
mod registry;
pub mod remote;
mod shorten;
mod snapshots;
mod state;
mod store_proto;
mod sync;
pub mod tasks;
mod unused;

pub use absent::{AbsentRecord, AbsentUpdate};
pub use base_rebuild::{
    BaseRequestState, MAX_LOST_ATTEMPTS, base_request_state, open_base_request,
};
pub use checkpoint::{CheckpointTrigger, checkpoint_due};
pub use classification::{MAX_REPLACEMENT_PACKS, PackClassification};
pub use content_delete::{ContentDelete, NeedsView};
pub use error::{CoordError, RefError, WalError};
pub use expiry::ExpiryReport;
pub use handle::{ObjectAccess, RepoHandle, config_with_settings, contents_of};
pub use progress::{Progress, Reporter};
pub use publish::PublishResult;
pub use registry::{
    EVICTED_PREFIX, EvictReport, FailedRead, Registry, evicted_dir, follow_scratch_dir, free_space,
    remove_deleted_objects,
};
pub use remote::{BlockCache, RemotePacks};
pub use snapshots::{
    CoverageSnapshot, FetchView, PublicationView, is_storage_id, validate_manifest,
};
pub use sync::{PackPlan, ReadGuard, SyncLevel};
pub use tasks::{Begin, TaskHandle, TaskRecord, Tasks};

/// The tier-2 **base packs** of a manifest: tier 2, not a derived history pack
/// (D18). Exactly one after `compact --base`; several after `import --direct`
/// of a multi-pack set (large-repository measurement: 11, the 32 GB base among 5 MB
/// packs — picking "max seq" there chose a 5 MB pack as the base).
pub fn base_packs(m: &walgit_proto::v1::Manifest) -> Vec<&walgit_proto::v1::PackRef> {
    m.packs
        .iter()
        .filter(|p| p.tier == 2 && p.kind != walgit_proto::v1::PackKind::History as i32)
        .collect()
}

/// The base pack proper: the biggest tier-2 non-history pack.
pub fn base_pack(m: &walgit_proto::v1::Manifest) -> Option<&walgit_proto::v1::PackRef> {
    base_packs(m).into_iter().max_by_key(|p| p.pack_size)
}
pub use unused::{MarkRequest, MarkedSet, Needs};
