# walgit cross-crate contract

Context: **the original cross-crate interface contract (2026-08-18/19, written so eight owners could build the
crates in parallel)**, kept as the reference for names and shapes. Rule still in force: *extend, do not rename*
— a type or function listed here is relied on by another crate. **Where this file and the code disagree, the
code is right and this file is stale**; verify with `rg`/`cargo doc` before relying on a signature. Known
supersessions (2026-08-20 sweep): `RepoHandle::sync()` is now the *Serve* level of the sync-level family
(`sync_refs` / `sync` = Serve / `sync_full` / `sync_objects`, `AGENTS.md §2.3`); auth is none/token/oidc
(`AGENTS.md §1.3`, with explicit admin principals); the server router is `web/API.md` + `AGENTS.md D15/D20/D26/D27`; the packfile replacement target is [PACKFILE_URI_DESIGN.md](PACKFILE_URI_DESIGN.md).
Runtime bundle contracts are removed; retained protobuf messages exist only for durable replay.

Shared interfaces between crates. Implement exactly these names/shapes; extend freely, do not rename.
Original owners (parallel batch): StoreS3, StoreGcs, StoreCoord, GitEngine, Wal, Server, Bundle, Cli.
Read `AGENTS.md` first (design §1–§2, decisions §3; the original layout/phases/config draft is the measurement log).

## Existing (do not rewrite; extend only)
- `walgit-proto`: prost types from `proto/walgit/v1/wal.proto` (Manifest, LogSegmentRef, LogEntry, PackRef,
  RefTransaction/RefUpdate, Checkpoint(+Ref), RefSnapshot/Ref, Lease, BundleList/BundleEntry); `keys::*`;
  `frame::{encode_entries,decode_entries}` (uvarint-framed log encoding); `time::*`; `keys::POLICY` (`policy.json` rule language, `docs/POLICY.md`); `keys::STORAGE_DIR`.
- `walgit-store`: `ObjectStore` trait (`Version` opaque CAS token, `GetOptions{if_none_match,if_match,range}`,
  `GetResult::{NotModified,Object}`, `PutMode::{Overwrite,Create,Update(Version)}`, `PutBody::{Bytes,Stream,File}`,
  `PutOptions`, `StoreError::{NotFound,PreconditionFailed{current},Conflict,Retryable,InvalidArgument,Other}`,
  `ObjectStoreExt`, `Prefixed`, `memory::MemoryStore`, `util::{collect,once,file_stream,backoff,retry}`),
  placeholder modules `coord.rs`, `gcs.rs`, `s3.rs`.
- `walgit-config`: `Config` for walgit.toml (+ `WALGIT__` env overrides, `PORT`); `Config::with_settings` accepts
  only `[maintenance]`, `[packs]`, `[upstream]`, `[refs]` and `[packfile_uri]` in repo-scoped settings.
  `PacksConfig` owns lifecycle thresholds and whole-operation memory budgets; removed compaction keys are
  rejected on host/new-write paths. Durable-only transition rules live in `PACKFILE_MIGRATION.md`.

## walgit-git (owner: GitEngine)

```rust
pub struct RepoId { owner: String, name: String }
// FromStr("owner/name" | "owner/name.git"), Display "owner/name". Validation: each part ASCII [A-Za-z0-9._-],
// no leading '.', not "..", 1..=100 chars. fn owner(), name(), store_prefix() (walgit_proto::keys::repo_prefix),
// local_dir(root:&Path)->PathBuf (= root/owner/name.git), storage_dir(root, storage_id) (= root/owner/name@<id>.git;
// an empty ID gives local_dir).
pub enum ObjectFormat { Sha1, Sha256 } // From<walgit_config::ObjectFormat>, <-> gix_hash::Kind, as_str()

/// Bare git repo on local disk in standard layout (objects/pack/*.{pack,idx}, loose refs + packed-refs, HEAD,
/// config with repositoryformatversion / extensions.objectformat) readable by gix AND upstream git.
/// Clone-able handle (Arc inside), thread-safe.
pub struct LocalRepo;
impl LocalRepo {
  pub fn init(root: &Path, id: &RepoId, format: ObjectFormat) -> Result<Self, GitError>;
  pub fn open(root: &Path, id: &RepoId) -> Result<Option<Self>, GitError>;
  pub fn id(&self) -> &RepoId; pub fn path(&self) -> &Path; pub fn object_format(&self) -> ObjectFormat;
  pub fn gix(&self) -> gix::Repository;          // per-thread handle from shared ThreadSafeRepository
  pub fn refresh(&self) -> Result<(), GitError>;  // re-read odb/refs after pack/ref changes

  // ---- packs
  /// = git index-pack: stream in, write objects/pack/pack-<checksum>.{pack,idx}; thin packs resolved against
  /// the odb (--fix-thin); verify checksum; opts.fsck => object-level validation. Empty input => Ok(None).
  pub async fn ingest_pack<R: tokio::io::AsyncRead + Unpin + Send + 'static>(&self, pack: R, opts: IngestOptions)
      -> Result<Option<IngestedPack>, GitError>;
  pub struct IngestOptions { pub fsck: bool, pub max_bytes: Option<u64>, pub thin: bool }
  pub struct IngestedPack { pub checksum: gix_hash::ObjectId, pub pack_path: PathBuf, pub idx_path: PathBuf,
      pub pack_size: u64, pub idx_size: u64, pub object_count: u64 }
  /// As ingest_pack, but the pack stays in a private directory below `parent`. The serving copy does not change.
  pub async fn stage_pack(&self, parent: &Path, pack: impl AsyncRead, opts: IngestOptions) -> Result<StagedPack, GitError>;
  pub struct StagedPack { pub view: LocalRepo, pub pack: Option<IngestedPack>, .. }  // view: the pack and the serving copy
  /// Links a pack that the manifest names into objects/pack/. The source stays. Blocks, and does not refresh.
  pub fn adopt_pack(&self, pack: &IngestedPack) -> Result<(), GitError>;
  /// Atomically move downloaded files into objects/pack/ (rename), then refresh.
  pub async fn install_pack(&self, pack: &Path, idx: &Path, extra: &[PathBuf]) -> Result<(), GitError>;
  /// Delete .pack/.idx/.rev/.bitmap. Caller guarantees no readers (wal holds a lock).
  pub fn remove_pack(&self, checksum: &gix_hash::oid) -> Result<(), GitError>;
  pub fn has_pack(&self, checksum: &gix_hash::oid) -> bool;     // the pack and its index are installed
  pub fn packs(&self) -> Result<Vec<PackInfo>, GitError>;
  pub struct PackInfo { pub checksum: gix_hash::ObjectId, pub pack_size: u64, pub idx_size: u64,
      pub object_count: u64, pub has_rev: bool, pub has_bitmap: bool }
  pub fn pack_path(&self, checksum: &gix_hash::oid) -> PathBuf; // objects/pack/pack-<hex>.pack (idx: set_extension)

  // ---- refs
  /// All refs sorted by name incl. peeled tags + HEAD symbolic target. `From` both ways with
  /// walgit_proto::v1::RefSnapshot.
  pub fn refs(&self) -> Result<RefSnapshotData, GitError>;
  /// Atomic all-or-nothing. check_old => verify old_oid (zero = must not exist). Supports HEAD symbolic update.
  /// Error GitError::RefConflict{name, expected, actual}.
  pub fn apply_ref_txn(&self, txn: &walgit_proto::v1::RefTransaction, check_old: bool) -> Result<(), GitError>;
  /// Replace ALL refs + HEAD (write packed-refs directly; must be fast for 500k refs).
  pub fn load_ref_snapshot(&self, snap: &walgit_proto::v1::RefSnapshot) -> Result<(), GitError>;
  pub fn pack_refs(&self) -> Result<(), GitError>;

  // ---- objects
  pub fn has_object(&self, oid: &gix_hash::oid) -> bool;
  /// Every object reachable from tips exists. `stop_at_existing_refs` => stop at objects reachable from
  /// current refs (rev-list --objects <tips> --not --all). Error GitError::MissingObject{oid}.
  pub fn check_connectivity(&self, tips: &[gix_hash::ObjectId], stop_at_existing_refs: bool) -> Result<(), GitError>;
  /// The same walk with a rule for absent blobs. `AbsentMode::Strict` is `check_connectivity`;
  /// `Permit(Arc<AbsentSet>)` accepts the blobs of the set; `Collect` accepts every absent blob.
  /// Commits, trees and ref targets are strict in each mode, also when the set has their ID.
  /// Returns the accepted blobs. With `Permit` the walk does not look for them, so they can be present.
  pub fn check_connectivity_with(&self, tips: &[gix_hash::ObjectId], stop_at_existing_refs: bool, mode: AbsentMode)
      -> Result<AbsentSet, GitError>;
  /// On a blocking thread, with `tips: Vec<gix_hash::ObjectId>` and `deadline: Option<Instant>` (see `stop`).
  pub async fn check_connectivity_with_async(..) -> Result<AbsentSet, GitError>;

  // ---- protocol, server side
  /// protocol v2 `fetch`: parsed args in, pkt-line response out (acknowledgments, shallow-info, wanted-refs,
  /// packfile-uris (empty), packfile with sideband) per git protocol-v2 doc. Pack via gix_pack::data::output
  /// (count + entries with delta reuse from on-disk packs). Engine selectable (UploadPackEngine::{Gix,Git}).
  pub async fn upload_pack<W: tokio::io::AsyncWrite + Unpin + Send>(&self, req: UploadPackRequest, out: W)
      -> Result<UploadPackStats, GitError>;
  /// Raw passthrough: spawns `git upload-pack --stateless-rpc` (GIT_PROTOCOL set) — used for v0 and for
  /// engine=Git.
  pub async fn upload_pack_raw<R, W>(&self, protocol: Protocol, body: R, out: W) -> Result<(), GitError>;
  /// v2 ls-refs from the ref snapshot; efficient prefix filtering.
  pub fn ls_refs(&self, args: &LsRefsArgs) -> Result<Vec<LsRefsLine>, GitError>;
  pub struct LsRefsArgs { pub ref_prefixes: Vec<String>, pub symrefs: bool, pub peel: bool, pub unborn: bool }
  /// v0 advertisement with capabilities.
  pub fn advertise_refs_v0(&self, service: Service, out: &mut Vec<u8>) -> Result<(), GitError>;
  /// The same with additional capabilities, e.g. `no-thin`.
  pub fn advertise_refs_v0_with(&self, service: Service, out: &mut Vec<u8>, selectors: Option<&[String]>,
      extra: &[&str]) -> Result<(), GitError>;
  pub enum Service { UploadPack, ReceivePack }  // FromStr("git-upload-pack"|"git-receive-pack")

  // ---- upstream git helpers
  pub async fn git(&self, args: &[&str]) -> Result<std::process::Output, GitError>; // cwd=repo, GIT_DIR set
  pub async fn repack(&self, opts: RepackOptions) -> Result<RepackResult, GitError>;
  pub struct RepackOptions { pub mode: RepackMode /* Geometric{factor} | Full */, pub write_bitmap: bool,
      pub write_midx: bool, pub keep: Vec<gix_hash::ObjectId> }
  pub struct RepackResult { pub new_packs: Vec<PackInfo>, pub removed: Vec<gix_hash::ObjectId> }

}

pub mod content_rule {  // which blobs a history must have. The functions block: use a blocking thread.
  pub struct PathList;  // ordered patterns, last match wins, `!` excludes, empty = every path
  impl PathList {
    pub fn parse(patterns: &[String]) -> Result<Self, GitError>;  // InvalidInput names the position only
    pub fn allows(&self, path: &BStr) -> bool;
  }
  /// `required` and `excluded` are disjoint. `special` has the special files of both.
  pub struct Selection { pub required: AbsentSet, pub excluded: AbsentSet, pub special: SpecialFiles }
  /// Blobs in the tree of each start and in the trees of the commits of `tip` that no start leads from. A start
  /// after another start adds nothing. Reads no blob.
  /// The walk is by path, and a few objects can have more paths than any walk can read: only `stop` limits it.
  pub fn select_contents(git_dir: &Path, starts: &[ObjectId], tip: &ObjectId, paths: &PathList, stop: &StopSignal)
      -> Result<Selection, GitError>;
  /// The IDs that the repository and its alternates do not have. Never fetches.
  pub fn missing_contents(git_dir: &Path, ids: &AbsentSet, stop: &StopSignal) -> Result<AbsentSet, GitError>;
}
/// `index-pack` checks a `.gitmodules` or `.gitattributes` blob only beside its tree. This checks the blobs that
/// arrive later.
pub mod special_files { pub type SpecialFiles = BTreeSet<(ObjectId, BString)>; }  // a blob and its name in a tree
pub mod stop {  // the end of blocking work. The drop of a future does not end its `spawn_blocking` closure
  pub struct StopSignal;  // never(); check(): GitError::TimeLimit after the deadline or the drop of the future
  /// Runs `work` on a blocking thread. `work` must examine its signal.
  pub async fn stoppable<T, E: From<GitError>>(deadline: Option<Instant>,
      work: impl FnOnce(&StopSignal) -> Result<T, E>) -> Result<T, E>;
}
pub mod stored_contents {  // the contents that a repository has. The functions block: use a blocking thread.
  pub struct StoredBlob { pub id: ObjectId, pub size: u64, pub stored_size: u64 }
  /// The blobs of `ids`, or all blobs. An absent ID is an error.
  pub fn stored_blobs(git_dir: &Path, ids: Option<&AbsentSet>, stop: &StopSignal) -> Result<Vec<StoredBlob>, GitError>;
  /// All objects of `tips` without those of `known`. An absent object that `absent` does not name is an error.
  pub fn objects_of_tips(git_dir: &Path, tips: &[ObjectId], known: &[ObjectId], absent: &AbsentSet, stop: &StopSignal)
      -> Result<AbsentSet, GitError>;
}
pub mod remote_access {  // the one way to contact a remote that a caller names (D51)
  pub enum Credential { None, HttpsToken{username,token}, SshKey{private_key,known_hosts} }  // Debug prints the kind
  pub struct RemoteUrl;    // parse(&str), as_str(), host(). https, http, ssh, user@host:path. Never a password or query
  pub struct OpenRemote<'a> { url, credential, private_hosts, parent, git, ssh, deadline }
  pub struct RemoteAccess; // checked and pinned addresses plus a private directory. Drop deletes the key files
  impl RemoteAccess {
    pub async fn open(req: OpenRemote<'_>) -> Result<Self, RemoteError>;  // no connection to the remote yet
    /// Returns stdout. Drop of the future or the deadline kills the whole process group.
    pub async fn run(&self, cmd: RemoteCommand<'_>) -> Result<Vec<u8>, RemoteError>;
    pub async fn list_refs(&self, deadline: Instant) -> Result<RemoteRefs, RemoteError>;  // branches and tags
    /// Waits at most 5 s for the end of the killed processes, then deletes the private directory and reports an error.
    pub async fn close(self) -> io::Result<()>;
  }
  pub struct RemoteCommand<'a> { args, config, stdin, max_stdout, deadline }  // the size of a pack on disk has no limit here
  /// `git` with an empty environment plus a fixed list, no host configuration and no credential.
  pub fn base_command(git: &Path, home: &Path) -> Command;
  /// Mode 0700, with a shared lock on `<parent>/.lock`. `create` blocks.
  pub struct PrivateDir;   // create(parent, prefix), path()
  /// Deletes what a dead process left. Does nothing while any PrivateDir below `parent` exists.
  pub async fn clear_leftovers(parent: &Path, prefix: &'static str) -> io::Result<()>;
  pub enum RemoteError { Invalid, Refused, Failed(Failure), Limit(Limit), Local }  // constant texts; code() for an API
  /// code(): remote_auth_failed, remote_host_key_mismatch, remote_not_found, remote_unreachable (Resolve, Connect),
  /// remote_tls_failed, and remote_failed for each other cause (D73).
  pub enum Failure { Authentication, HostKey, Redirect, NotFound, Resolve, Connect, Tls, Protocol, Other }
}
pub mod remote_commits {  // does a remote have a commit, and does a ref of it contain the commit? (D77)
  pub struct Question { pub sha: ObjectId, pub reference: Option<String> }
  pub enum Exists { Yes, No, Unknown(&'static str) }               // No and Contained::No only after a proof
  pub enum Contained { Yes, No, RefAbsent, Unknown(&'static str) }  // the reason is a constant
  pub struct Finding { pub exists: Exists, pub contained: Option<Contained>, pub ref_commit: Option<ObjectId> }
  pub struct Tested { pub findings: Vec<Finding>, pub bytes: u64, pub limit: Option<&'static str> }
  /// At most 4 `git` at the same time. A limit after the list of the refs keeps each proven result. An error only
  /// without any result, or after a local failure. The files stay until `RemoteAccess::close`.
  pub async fn test_commits(access: &RemoteAccess, questions: &[Question], max_bytes: u64, deadline: Instant)
      -> Result<Tested, RemoteError>;
}
pub mod live_packs {  // links to the packs that a manifest names. The serving copy can have more, for example of a lost push
  pub struct LivePack { pub checksum: ObjectId, pub pack: PathBuf, pub idx: PathBuf }
  /// The local files. Only a derived history pack can be absent. Another one is GitError::AbsentPack { checksum }.
  pub fn live_packs(repo: &LocalRepo, packs: &[PackRef]) -> Result<Vec<LivePack>, GitError>;
  /// Replaces the content of `dir`. Links `.pack`, an existing `.rev` and then `.idx`. Hard links, so a later
  /// unlink of a pack does no harm; the link of a symlink is a symlink to its target.
  pub fn link_live_packs(packs: &[LivePack], dir: &Path) -> Result<(), GitError>;
}
pub mod content_fetch {  // a history without contents, then the named contents. Knows no manifest and no record
  pub const FETCH_PREFIX: &str;  // for remote_access::clear_leftovers
  pub struct Watch<'a> { deadline, max_bytes, stop: &dyn Fn() -> bool }  // max_bytes limits the received files, the joined pack and the result, each one alone
  pub struct Scratch;      // one private directory. Drop deletes it when the last blocking closure ends
  impl Scratch {
    pub async fn create(parent: &Path, git: &Path, id: &RepoId, format: gix_hash::Kind) -> Result<Arc<Self>, GitError>;
    pub fn fetch_dir(&self) -> PathBuf;  // the received objects plus the linked packs
    /// `live_packs::link_live_packs` and a `.promisor` file for each pack. `guard` drops after the last link.
    pub async fn link_live(self: &Arc<Self>, packs: Vec<LivePack>, guard: impl Send) -> Result<(), GitError>;
    /// Commits, trees and tags. The remote learns only the IDs of `haves`. Returns the tips that were absent.
    pub async fn fetch_history(self: &Arc<Self>, access, haves, tips, watch) -> Result<Vec<ObjectId>, FetchError>;
    /// `named` has the contents that a tag names: a remote always sends these.
    pub async fn check_no_contents(&self, named: &AbsentSet) -> Result<(), FetchError>;  // FilterUnsupported
    pub async fn fetch_contents(&self, access, ids: &AbsentSet, watch) -> Result<(), FetchError>;  // these blobs only
    /// One pack without the objects of the linked packs, in an own repository. A blob that `required` does not
    /// name stays out. None = nothing is new. The caller walks this repository before it publishes the pack.
    pub async fn join(self: &Arc<Self>, required: &AbsentSet, present: &[ObjectId], fsck: bool, watch)
        -> Result<(LocalRepo, Option<IngestedPack>), FetchError>;
    /// Checks the `files` that `pack` has. `repo` and `pack` are the result of `join`. InvalidPack = a bad file.
    pub async fn check_special(self: &Arc<Self>, repo: &LocalRepo, pack: &IngestedPack, files: SpecialFiles, watch)
        -> Result<(), FetchError>;
  }
  pub struct IndexPackOptions { pub fsck: bool, pub thin: bool }
  /// `index-pack` in a private repository. An absent `.gitattributes` or `.gitmodules` blob is not a defect.
  pub async fn index_pack_with_absent(git: &Path, git_dir: &Path, pack: &Path, opts: IndexPackOptions)
      -> Result<IngestedPack, GitError>;
  /// InvalidPack = `index-pack` refused the objects of the remote. Git = a defect on this side.
  pub enum FetchError { Remote(RemoteError), Git(GitError), InvalidPack(GitError), FilterUnsupported, TooLarge,
                        Interrupted }
}
pub mod push_filter {  // a pushed pack without the contents that a path list excludes. Knows no manifest and no record
  pub const PUSH_PREFIX: &str;  // for remote_access::clear_leftovers
  pub struct PushScratch;  // one private directory. Drop deletes it when the last blocking closure ends
  impl PushScratch {
    /// The private repositories see only `packs`, never the complete serving copy.
    pub async fn create(parent: &Path, git: &Path, serving: &LocalRepo, packs: Vec<LivePack>)
        -> Result<Arc<Self>, GitError>;
    /// Indexes the pack in the private directory. The serving copy does not change.
    pub async fn receive(self: &Arc<Self>, pack: impl AsyncRead, opts: IngestOptions) -> Result<ReceivedPack, GitError>;
    /// Replaces the live packs and the refs, for a new attempt. Both must be from the same state.
    pub async fn reopen(self: &Arc<Self>, received: &mut ReceivedPack, refs: Arc<RefSnapshotData>,
        packs: Vec<LivePack>) -> Result<(), GitError>;
    /// Walks what `tips` add to the refs. An absent commit or tree is an error, an absent blob is not.
    /// The walk ends at `deadline` and when the caller drops the future.
    pub async fn select(self: &Arc<Self>, received: &ReceivedPack, tips: Vec<ObjectId>, paths: PathList,
        deadline: Option<Instant>) -> Result<PushSelection, GitError>;
    /// Checks `files`, which `received` must have. Some = the refusal of `git`. Err = a defect on this side.
    pub async fn check_special(self: &Arc<Self>, received: &ReceivedPack, files: &SpecialFiles)
        -> Result<Option<GitError>, GitError>;
    /// A pack with exactly the objects of `keep`. Uses the files of `last` again if its list is equal.
    pub async fn filter(self: &Arc<Self>, received: &ReceivedPack, keep: Vec<ObjectId>, last: Option<FilteredPack>)
        -> Result<FilteredPack, GitError>;
  }
  pub struct ReceivedPack { pub view: LocalRepo, pub received_bytes: u64, .. }  // sent(): without the bases of a thin pack
  /// `excluded` and `special` also have blobs that the client did not send.
  pub struct PushSelection { pub keep: Vec<ObjectId>, pub required: AbsentSet, pub excluded: AbsentSet,
                             pub special: SpecialFiles }
  pub struct FilteredPack { pub view: LocalRepo, .. }  // pack(): None = the push brings no object
  /// The IDs that the local indexes of the packs `live` have. An absent index is an error.
  pub async fn in_live_packs(repo: &LocalRepo, live: Vec<ObjectId>, ids: Vec<ObjectId>) -> Result<AbsentSet, GitError>;
}
pub mod pkt;      // pkt-line read/write, flush/delim/response-end, sideband encode; Protocol::{V0,V2} from
                  // GIT_PROTOCOL header; command/arg parsing for v2 (ls-refs, fetch)
pub mod receive;  // parse receive-pack request: caps + commands ("old new refname\0caps"), push-options,
                  // => (walgit_proto::v1::RefTransaction, ReceiveCaps{report_status_v2, side_band_64k,
                  // atomic, quiet, push_options, agent, object_format}); pack bytes follow in the same body.
                  // `report_status(caps, unpack: Result, per_ref: &[(name, Result<(),String>)], out)` writer
                  // producing report-status(-v2), sideband-framed when requested.
pub enum GitError { Io, Gix(Box<dyn Error+Send+Sync>), Pack, RefConflict{name,expected,actual}, MissingObject{oid},
                    Fsck(String), Subprocess{cmd,status,stderr}, InvalidInput(String), Protocol(String), TimeLimit }
```

## walgit-store::coord (owner: StoreCoord)

```rust
/// Generic read-modify-write CAS loop on a protobuf object. `f(None)` when absent. Returning `None` from `f`
/// aborts with Ok(None). Retries on PreconditionFailed (re-reading) up to `max_retries`, on Retryable
/// and Conflict with backoff. Returns the written meta + value.
pub async fn cas_update<T: prost::Message + Default, F>(store: &dyn ObjectStore, key: &str, max_retries: u32, f: F)
    -> Result<Option<(ObjectMeta, T)>, CoordError>
  where F: FnMut(Option<&T>) -> Result<Option<T>, CoordError>;
/// Read a protobuf object with its version. Ok(None) if absent.
pub async fn get_message<T: prost::Message + Default>(store: &dyn ObjectStore, key: &str)
    -> Result<Option<(ObjectMeta, T)>, CoordError>;
pub async fn get_message_if_changed<T>(store, key, known: &Version) -> Result<Option<(ObjectMeta, T)>, CoordError>;

/// Lease = walgit_proto::v1::Lease at `key`, acquired by Create or by Update over an expired lease.
pub struct LeaseGuard; // holds store handle, key, holder id, current Version; Drop => best-effort release
impl LeaseGuard {
  pub async fn heartbeat(&mut self, ttl: Duration) -> Result<(), CoordError>;      // CAS-extend expires_at
  pub async fn release(self) -> Result<(), CoordError>;                            // CAS delete
  pub fn spawn_heartbeat(self: Arc<Mutex<Self>>, every: Duration, ttl: Duration) -> tokio::task::JoinHandle<()>;
  pub fn holder(&self) -> &str; pub fn expires_at(&self) -> SystemTime;
}
pub async fn try_acquire(store: DynStore, key: &str, holder: &str, purpose: &str, ttl: Duration)
    -> Result<Option<LeaseGuard>, CoordError>;   // None = held by someone else and not expired
pub async fn acquire(store, key, holder, purpose, ttl, wait_up_to: Duration) -> Result<Option<LeaseGuard>, CoordError>;
pub fn instance_id() -> &'static str; // explicit instance name/id, hostname+pid, or uuid; computed once
pub enum CoordError { Store(StoreError), Decode(prost::DecodeError), Aborted, RetriesExhausted{key, attempts}, Other }
```

## walgit-store backends (owners: StoreS3, StoreGcs)

```rust
// s3.rs
pub struct S3Store; impl S3Store { pub async fn new(cfg: &walgit_config::StoreConfig) -> anyhow::Result<Self>; }
// gcs.rs
pub struct GcsStore; impl GcsStore { pub async fn new(cfg: &walgit_config::StoreConfig) -> anyhow::Result<Self>; }
// lib.rs
pub async fn open_store(cfg: &walgit_config::Config) -> anyhow::Result<DynStore>; // by cfg.store.backend, applies Prefixed(cfg.store_prefix())
```
Contract tests: `crates/walgit-store/tests/contract.rs` with a `run_contract(store: DynStore)` suite executed for
memory always, for s3 when `WALGIT_TEST_S3_ENDPOINT` set (bucket `WALGIT_TEST_BUCKET`, default "walgit-test"),
for gcs when `WALGIT_TEST_GCS_BUCKET` set.

## walgit-wal (owner: Wal)

```rust
pub struct Registry;   // one per process: DynStore + Arc<Config> + cache_root; DashMap<RepoId, Arc<RepoHandle>>
impl Registry {
  pub fn new(store: DynStore, cfg: Arc<walgit_config::Config>) -> Arc<Self>;
  /// Open existing (materialize local copy lazily). Err(WalError::NotFound) if manifest.pb is absent or
  /// a deleted entry. Does not wait for the removal of a deleted repository.
  pub async fn open(&self, id: &RepoId) -> Result<Arc<RepoHandle>, WalError>;
  /// CAS-create manifest.pb with a new storage ID. Err(WalError::AlreadyExists). Over a deleted entry, it first removes
  /// the objects that the entry lists. An open handle is the answer only after a freshness check.
  pub async fn create(&self, id: &RepoId, format: ObjectFormat) -> Result<Arc<RepoHandle>, WalError>;
  pub async fn open_or_create(&self, id: &RepoId, format: ObjectFormat) -> Result<Arc<RepoHandle>, WalError>;
  pub async fn list(&self) -> Result<Vec<RepoId>, WalError>;   // delimited listings, then a GET of each manifest.pb; no deleted entries
  /// Replace manifest.pb with a deleted entry (CAS), then remove the objects that it lists. A repeat continues a stopped
  /// removal. Err(NotFound) if nothing is left to remove.
  pub async fn delete(&self, id: &RepoId) -> Result<(), WalError>;
  /// The same, only for the repository with this storage ID ("" = without one). Err(StorageMismatch) for another live
  /// repository; nothing changes then.
  pub async fn delete_if(&self, id: &RepoId, storage_id: Option<&str>) -> Result<(), WalError>;
  pub fn store(&self) -> &DynStore; pub fn config(&self) -> &Arc<Config>;
  /// One pass of the cache cleanup. Above the target (cache.max_bytes, or the watermark in disk mode) it deletes
  /// directories that no request opened, then the packs of repositories without an object access for
  /// evict_idle_after, the oldest first. Refs, state and handle stay. The limit is soft: a repository in use
  /// keeps its packs. Here max_bytes = 0 is the target 0; the loop of the server does not start with it.
  /// The stop of the server waits for a running pass. A create waits for a running removal of the same name.
  pub async fn evict_idle(&self) -> Result<EvictReport, WalError>;
}
pub struct EvictReport {
  pub evicted: usize,               // open repositories that lost one or more files of a named pack
  pub remaining_bytes: u64,         // sum of the file lengths in all repository directories after the pass, and in evicted_dir
  pub removed_directories: usize,   // deleted directories without a handle
  pub unnamed_pack_bytes: u64,      // packs of open repositories that neither the manifest nor a pending removal names; they stay
}
pub const EVICTED_PREFIX: &str;     // name prefix below evicted_dir; the start of the server and each pass delete such entries
pub fn evicted_dir(cache_root: &Path) -> PathBuf;
pub struct RepoHandle;
impl RepoHandle {
  pub fn id(&self) -> &RepoId;
  pub fn local(&self) -> &LocalRepo;
  pub fn store(&self) -> &Prefixed;                       // manifest.pb at the name, all other keys in the storage folder
  pub fn manifest(&self) -> Arc<walgit_proto::v1::Manifest>;   // last known
  pub fn manifest_version(&self) -> Option<Version>;
  /// Freshness check (conditional GET on manifest.pb; honors wal.freshness_ttl) + catch-up (download new
  /// packs, apply log entries after our seq, apply COMPACT: install new pack, remove superseded). Returns a
  /// read guard; while any guard is alive no pack is removed locally. Every request calls this first.
  pub async fn sync(&self) -> Result<ReadGuard<'_>, WalError>;
  /// All local refs and the manifest of the same state, read under `sync_mutex` without a request to the store.
  pub async fn refs_and_manifest(&self) -> Result<(Arc<RefSnapshotData>, Arc<Manifest>), WalError>;
  /// Force full re-materialize from store (repair).
  pub async fn rematerialize(&self) -> Result<(), WalError>;
  /// Publish a push. `pack` is on the disk, in a private directory or in this handle's local repo. The publisher
  /// links it, and the local repo gets it only after the CAS. Steps: upload pack+idx to wal/<sha>.{pack,idx} (skip if exists) ‖ verify txn old values against
  /// synced refs; then CAS: append LogEntry to log (new segment object per batch on regional buckets),
  /// cas_update manifest (head_seq+1, packs+=, log_segments+=); on PreconditionFailed: re-sync, re-verify
  /// old values (RefConflict per ref → whole push rejected unless !atomic and per-ref reporting), retry.
  /// Then adopt the packs and apply refs locally. Coalesces concurrent publishes on this handle (wal.batch_window/max_batch).
  /// A failed batch gives each of its pushes an error of the same type. `Retry`: other writers won each attempt and
  /// nothing landed (HTTP 503). `CommitUnknown`: the manifest CAS can have landed or can still land (HTTP 500).
  /// `base_revision`: `Manifest.revision` of the manifest that the caller had before its first test of an object.
  /// AbsentConflict: a request added a mark or a batch deleted contents after it. Only a test gives None, which
  /// conflicts after each delete of contents.
  pub async fn publish_push(&self, pack: Option<IngestedPack>, txn: RefTransaction, meta: HashMap<String,String>,
      base_revision: Option<u64>) -> Result<PublishResult, WalError>;
  pub struct PublishResult { pub seq: u64, pub per_ref: Vec<(String, Result<(), RefError>)> }
  pub async fn publish_ref_update(&self, txn: RefTransaction, meta, base_revision: Option<u64>) -> Result<PublishResult, WalError>;
  /// The absent-blob record that `manifest` names; None without one. An error means: stop without a change.
  pub async fn load_absent(&self, manifest: &Manifest) -> Result<Option<Arc<AbsentRecord>>, WalError>;
  /// publish_push with a new record version: pack, refs and record land in one CAS. `synced`: the caller did
  /// the freshness check. While a repository has a record, each request with a pack needs an update, also with
  /// an equal record; publish_push with a pack gives AbsentConflict. IDs that a new pack brings leave the record.
  pub async fn publish_push_with_absent(&self, pack: Option<IngestedPack>, txn: RefTransaction,
      meta: HashMap<String,String>, absent: AbsentUpdate, synced: bool) -> Result<PublishResult, WalError>;
  /// The marks for unused contents that `manifest` names; None without one. An error means: stop without a change.
  pub async fn load_unused(&self, manifest: &Manifest) -> Result<Option<Arc<MarkedSet>>, WalError>;
  /// Replaces the marks and the ranges. AbsentConflict: calculate again. StateChanged: only the caller of the
  /// request can decide.
  pub async fn publish_marks(&self, base: &Manifest, mark: MarkRequest, absent: Option<AbsentUpdate>, meta)
      -> Result<PublishResult, WalError>;
  /// Writes the first content state number. A present number stays.
  pub async fn start_content_state(&self) -> Result<(), WalError>;
  /// CAS of only the manifest. `change` gets a copy with the new revision, runs again after each lost CAS, and
  /// returns false if there is nothing to write.
  pub async fn change_manifest(&self, change: impl FnMut(&mut Manifest) -> bool) -> Result<bool, WalError>;
  /// A present `content_state` becomes the new revision. Returns false without a number. `base_revision` as above.
  pub async fn touch_content_state(&self, base_revision: u64) -> Result<bool, WalError>;
  /// Removes the marks of `ids` from the marks that `captured` names. Returns false if the marks changed since then.
  pub async fn drop_marks(&self, captured: &Manifest, ids: &AbsentSet) -> Result<bool, WalError>;
  /// Replaces live packs with packs that have the same objects. With `delete`, the outputs lose exactly its blobs,
  /// and the same CAS writes them into the record and removes their marks. StateChanged: the plan is too old.
  pub async fn seal_pack_replacement(&self, captured: &PublicationView, inputs: &[String], outputs: &[PackRef],
      snapshots: &[CoverageSnapshot], lease: &tokio::sync::Mutex<LeaseGuard>, delete: Option<&ContentDelete>)
      -> Result<u64, WalError>;
  /// The packs without a live entry and without an end time that have a blob of `absent` or no usable index.
  pub async fn packs_to_expire(&self, manifest: &Manifest, absent: &AbsentSet) -> Result<BTreeSet<String>, WalError>;
  /// COMPACT entry: new pack (already local, e.g. from LocalRepo::repack) superseding `supersedes`.
  pub async fn publish_compact(&self, new_pack: PackInfo, supersedes: Vec<gix_hash::ObjectId>, tier: u32)
      -> Result<u64, WalError>;
  /// Write checkpoint at current head (refs snapshot + pack set), then CAS manifest (checkpoint=, min_seq=,
  /// log_segments trimmed). Idempotent.
  pub async fn write_checkpoint(&self) -> Result<CheckpointRef, WalError>;
  /// Read log entries [from_seq, to_seq] from the store (provenance/rewind tooling).
  pub async fn read_log(&self, from_seq: u64, to_seq: Option<u64>) -> Result<Vec<LogEntry>, WalError>;
  pub fn last_access(&self) -> Instant;  pub fn touch(&self);   // each sync, also of the refs only
  /// Start of the last sync that asked for objects, local or remote. The cache cleanup reads this time and not
  /// last_access.
  pub fn last_object_access(&self) -> Instant;
  /// The cleanup removed the packs, and no object sync installed them again. packs_ready() is then false.
  pub fn packs_evicted(&self) -> bool;
}
/// The blobs that can be absent, and the rule that made them so. Stored as `absent/<sha256>.pb`.
pub struct AbsentRecord { pub object_format: String, pub blobs: Arc<AbsentSet>, pub ranges: Vec<ContentRange>,
                          pub paths: Vec<String> }
/// `base` is the manifest from which the caller calculated `record`.
pub struct AbsentUpdate; impl AbsentUpdate { pub fn new(base: &Manifest, record: AbsentRecord) -> Self; }
/// The blobs that no ref needs, each with the time of its first mark. Stored as `unused/<sha256>.pb`.
pub struct MarkedSet;
/// All blobs that no ref needs at the content state number `state`. An old mark keeps its time.
pub struct MarkRequest { pub state: u64, pub unused: Arc<AbsentSet> }
/// All that decides which contents the refs need: refs, ranges, paths and rule. `refs` are the refs of `manifest`.
pub struct NeedsView; impl NeedsView {
  pub async fn of(handle: &RepoHandle, manifest: &Manifest, refs: &Arc<RefSnapshot>) -> Result<Self, WalError>; }
/// The blobs that a replacement loses, each with the time of its mark. `tested`: the state for which the caller
/// proved that no ref needs them. `expire`: other packs that get the end time `delete_after`.
pub struct ContentDelete { pub deleted: Arc<MarkedSet>, pub tested: Arc<NeedsView>, pub expire: BTreeSet<String>,
                           pub delete_after: Timestamp }
/// The marked contents that the changed refs of a publish need. The publisher removes these marks in its CAS.
pub enum Needs { None, Ids(Arc<AbsentSet>), Unknown /* removes all marks */ }
/// AbsentConflict: the record changed since that manifest. Nothing landed: sync, load, calculate again, retry.
pub enum WalError { NotFound, AlreadyExists, Replaced /* the name has a new repository */, StorageMismatch, RefConflict{name, expected, actual}, AbsentConflict, Store(StoreError),
                    Coord(CoordError), Git(GitError), Corrupt(String), Invalid(String), Retry{attempts},
                    CommitUnknown(String), TooManyMarks, StateChanged, Io(std::io::Error), TooLarge{bytes, max} }
pub enum RefError { NonFastForward, Conflict{expected,actual}, Rejected(String), Missing }
```

## walgit-server (owner: Server)

```rust
pub struct AppState { pub cfg: Arc<Config>, pub store: DynStore, pub registry: Arc<walgit_wal::Registry>,
                      pub auth: Arc<auth::Authenticator> }
pub fn router(state: Arc<AppState>) -> axum::Router;
/// Bind, serve (HTTP/1.1 + h2c), graceful shutdown on SIGTERM/SIGINT/`shutdown` future.
pub async fn serve(state: Arc<AppState>, shutdown: impl Future<Output=()> + Send) -> anyhow::Result<()>;
// Routes (all under /{owner}/{repo}[.git]):
//   GET  /info/refs?service=git-upload-pack|git-receive-pack   (v0 advert or v2 capability advert per Git-Protocol)
//   POST /git-upload-pack   POST /git-receive-pack   (Content-Encoding: gzip supported; streaming both ways)
//     Limits of an upload-pack request after gzip: v0 10 MiB; v2 1 MiB for the command and 32 MiB for its
//     arguments. A larger request gets a pkt-line ERR with status 200.
//   GET  /HEAD  GET /objects/info/packs (404 unless dumb enabled)
//   POST /info/lfs/objects/batch  PUT/GET /info/lfs/objects/{oid}  POST /info/lfs/verify
//   PUT  /  (create repo, write permission; 201 has Walgit-Storage-Id)
//   DELETE /[?storage_id=<id>|none]  (admin permission; 412 for another repository, 400 for a malformed value)
// Non-repo: GET /healthz /readyz /metrics ; GET / (list repos, text/plain)
// Auth: verified Google identity; writes require write permission. Sync level depends on the endpoint
// (Refs, Serve, Full, or Objects; AGENTS.md §2.3).
```

## walgit-cli (owner: Cli)
`walgit --config walgit.toml <cmd>`: `serve` | `compact [owner/name|--all] [--once]` |
`repo create|list|info` | `wal ls|show|materialize --at-seq` | `synth --out DIR --size s|m|l [--commits N --files M]`
| `import --from GITDIR owner/name` | `config check|dump`. Also `Containerfile`, `compose.yaml` (rustfs +
walgit), `justfile`, `walgit.example.toml`, `tests/e2e.sh` (real git vs. server on memory store and on rustfs).
