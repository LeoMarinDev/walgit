# Round trips are the cost model

Context: **who needs to read this, and when.** Anyone (human or agent) touching a protocol that talks to the
bucket: the publish path (`walgit-wal/src/publish.rs`), sync levels and freshness (`sync.rs`, `handle.rs`),
checkpoints, compaction and its lease (`walgit-server/src/ops.rs`, `coord.rs`), pack delivery,
the remote reader, LFS, or the `ObjectStore` backends themselves — and anyone writing or triaging simulation
scenarios (`crates/walgit-server/tests/sim.rs`), because a sim fix that is correct but adds a happy-path request
is a regression, not a fix. Read it *before* designing the change, use §5 when writing the commit/PR, and
keep §2 current. It exists because walgit runs on a tmpfs host instances that own nothing but a bucket: every
user-visible latency is a sum of sequential GCS requests, and the manifest is a single CAS'd object with a hard
write-rate cap — so the number and shape of round trips *is* the performance design. Referenced from AGENTS.md
(read order and §5 working rules) and from the sim harness briefs.

**Correct is necessary, not sufficient.** walgit's only durable primitive is a bucket with ~60–80 ms per
request, one serialized overwrite per second per object, and no transactions beyond single-object CAS.
Every protocol we design on top (publish, sync, compaction, checkpoints, pack delivery, leases) is judged on two
axes at once:

1. **Safety/liveness** — the simulation suite (`crates/walgit-server/tests/sim.rs`) and the contract tests.
2. **Critical-path round trips** — how many *sequential* bucket requests a user-visible operation needs,
   and how many requests in total (cost, contention on CAS'd objects).

A change that is correct but adds a sequential round trip to a hot path is a regression. A fix for a
liveness bug that moves work onto the *failure* path and leaves the happy path at the same depth is the
right shape. This document is the thinking tool; apply it to every protocol change and say so in the commit.

## 1. The numbers (GCS measurements)
| Primitive | Cost | Notes |
|---|---|---|
| GET / PUT small object | 60–80 ms p50/p99 | one request = one round trip |
| Conditional GET (`If-None-Match`) → 304 | 15–18 ms | the cheapest "is anything new?" |
| HEAD | ≈ GET | never add one on a happy path (`download_object` skips it when `PackRef` already has the size) |
| 404 | free | probe, don't list |
| LIST | slow, paged, eventually-ish | never on a hot path (rule in AGENTS §5) |
| CAS overwrite of one object | serialized, ~1 write/s | a CAS'd object is a throughput cap; 412 is the normal contention signal |
| Range read of a big object | ~100 MB/s per connection | stripe for more; bulk bytes on their own pool |
| Compose | 1 request, no data transfer | ≤ 32 sources |

## 2. Budgets to defend (happy path, sequential depth → total requests)
| Operation | Depth | Requests | Where |
|---|---|---|---|
| Any read (`info/refs`, ls-refs, web refs/resolve) | 1 cond GET (or 0 within `freshness_ttl`) | 1 | `sync.rs::freshness_check` |
| Cold Refs sync | 1 manifest GET → 1 round (checkpoint refs ∥ log tail segments) | no checkpoint: 1 + tail (2 with one segment); checkpoint: 2 + tail | `registry.rs::open`, `sync.rs` |
| Old checkpoint without inline refs descriptor | manifest GET → committed checkpoint metadata GET → its refs GET (tail can overlap) | one additional GET compared with a new descriptor; the old address must come from committed metadata, never a guessed sequence path | `snapshots.rs::checkpoint_snapshot` |
| Push request / publish (`process_batch`) | 1 freshness GET → pack PUT ∥ idx PUT ∥ log PUT (1 round) → manifest CAS (1 round) | request: 5; already-synced publish: 4 | `publish.rs` |
| Compaction publish | same shape as push | — | `publish.rs::publish_compact_impl` |
| Conserving lifecycle | acquire lease → captured refs → full sync → each output publishes additively → final seal (lease heartbeat → refs revalidation → immutable log PUT → manifest CAS) | one additive publication per new physical checksum and one final CAS; an additive publication that loses its log slot syncs only the refs before it repeats (no pack download); from its fourth attempt, the seal holds back the pushes of its own host, with no additional request; after a rewrite of mixed packs, these calls follow the seal: one snapshot Create, then one lease heartbeat and one classification CAS for each 128 of all other captured packs that are not mixed, then one lease heartbeat and one certificate CAS if a group is complete; for each output that is already live and whose manifest entry lacks a side file, these calls follow the seal: one refs sync, then one PUT for each absent side file, then one manifest CAS; heartbeat GET/CAS calls and full-sync downloads are additional maintenance costs; with an absent-blob record, +1 GET for a cold handle and 0 for a warm handle; no change to ordinary push/read budgets | `pack_lifecycle.rs`, `classification.rs::seal_pack_replacement` |
| Coverage repair | captured snapshot Create → bounded batches of classification CAS → final certificate CAS | snapshot equality GET only on Create conflict; up to 128 classifications per batch; every certificate rechecks current policy and live membership; does not run for a repository with an absent-blob record | `pack_lifecycle.rs::repair_metadata` |
| Audit (`fsck`) | freshness (conditional GET) → local `git fsck` → `fsck.pb` PUT | 2; with an absent-blob record: +1 conditional GET before `git fsck` (packs and refs of one manifest), +1 GET of the record for a cold handle; a full audit: +1 GET, +1 conditional GET and +1 CAS for `pack-checks.pb`. `repair`: +1 conditional GET before the upstream fetch. The contents rule is in the manifest: 0 extra. If the rule has path patterns, `repair` also syncs the packs before the upstream fetch. If the rule refuses or excludes a content, `repair` also syncs the packs and publishes the record before the pack | `ops.rs` |
| Check of the packs (`verify-packs`) | freshness GET → GET of `pack-checks.pb` → for each pack: the index, then the pack → write of the records → GET of `pack-checks.pb` for the summary | for each pack 2 HEAD, 2 GETs of the last bytes and one GET for each 16 MiB, at most 4 at the same time; for each write of the records 1 GET, 1 conditional GET and 1 CAS. A pass without work: +1 GET for each repository. A pack that the store cannot read: 1 HEAD, 1 GET of at most 16 MiB and 1 GET of `manifest.pb` in each pass, and no write | `pack_checks.rs::run`, `maintain.rs::verify_unit` |
| Failed read of a pack | 0 in the request. After it, in a task: GET of `pack-checks.pb` → HEAD → GET of the failed place → GET of `manifest.pb` → write of the record | 1 GET of `pack-checks.pb` for each failed read, also if the pack has a finding. Only without a finding: 1 HEAD, 1 GET of at most 16 MiB, 1 GET of `manifest.pb`, and 1 GET, 1 conditional GET and 1 CAS for the record. The task of the host handles the reads in sequence, and at most 64 reads wait | `pack_checks.rs::watch_reads`, `registry.rs::repo_store` |
| Content fetch | freshness GET → policy GET → freshness GET → publish with a changed record | 9 with a warm handle; 3 if nothing changed; +1 GET for a cold record; +8 for each repeat after a lost record. The first sync also downloads the packs that are not local. If a live pack is then not on the host, the fetch syncs again: +1 conditional GET and the download of the missing packs for each repeat, at most 9 repeats for each read of the state. No LIST. The contents rule is in the manifest: 0 extra | `content_fetch.rs` |
| Reached commits | freshness GET → walk from the refs | 1 with local packs, 0 within `freshness_ttl`; the refs and the manifest come from the host. Remotely served packs: + the range reads of the commits that are not in the block cache. A cold host also downloads the packs, or only their indexes for remotely served packs. If a push lands between the sync and the read of the refs, the route syncs again, at most 3 syncs. No LIST, no write | `reached_commits.rs`, `reached.rs` |
| File list | freshness GET → memory cache → freshness GET → walk from the tree of the directory | 1 for a page in the memory cache, 2 for another page with local packs, 0 within `freshness_ttl`. The first check protects the cache from a deleted repository, the second one belongs to the sync of the packs. Remotely served packs: + the range reads of the trees of the page and of the headers of its contents that are not in the block cache. A cold host also downloads the packs, or only their indexes for remotely served packs. +1 GET for a cold record, only if a content of the page is absent. No LIST, no write | `file_list.rs` |
| Many blobs | freshness GET → reads of the objects | 1 with local packs, 0 within `freshness_ttl`; +1 GET of the absent-blob record for a cold handle, if the repository has one. Remotely served packs: + the range reads of the objects that are not in the block cache, one object after another. A cold host also downloads the packs, or only their indexes for remotely served packs. At most 3 syncs. No LIST, no write | `many_blobs.rs` |
| Native URI selection | existing fetch sync → exact coverage snapshot GET | normally +1 GET, shared maximum 3 attempts across all groups; current manifest/ref view capture adds no GET; optional index trailers are local bounded reads | `packfile_uri.rs::select`, `snapshots.rs::fetch_view` |
| Static pack/index GET | manifest revalidation → object HEAD → body/range GET | 3 warm requests; conditional 304/HEAD omits the body GET; cold registry open may add its normal snapshot/tail reads; no pack materialization or LIST | `packfile_uri.rs::get`, `static_object.rs` |
| Checkpoint | 1 cond GET (freshness) → refs PUT ∥ checkpoint PUT → manifest CAS | 3 rounds, 4 requests (was 6/6 until 2026-08-22: a bundle-list GET before the checkpoint PUT and a log GET for provenance times sat in the chain; times now come from the writer's own applied state, `bundle_key` is no longer looked up) | `checkpoint.rs` |
| Validated remote index admission | warm valid index: 0 store requests; absent/corrupt index: index GET (HEAD first only for old descriptors with unknown size), at most four indexes downloading concurrently | unchanged healthy store depth; corruption now triggers repair instead of admitting bad evidence. Checksums, lock, mmap and cleanup are local work; no LIST. Per-index checksum CPU cost occurs when constructing a new remote inventory, not per object lookup. | `index_cache.rs`, `remote.rs` |
| Final replacement evidence | coherent refs-level manifest capture → verified current index mappings → conservation/current-tip scan → existing log claim/CAS | warm indexes add 0 store requests; cold/bad evidence adds index GETs (HEAD only for unknown sizes), four concurrent downloads. One streaming index-union scan for each seal. Each CAS attempt adds an O(refs) local capture, the check of all current tips and the index load of only the packs that are new or have a changed descriptor since the attempt before; no pack download or LIST. This cost is not zero-read or constant-time seal certification. | `classification.rs`, `closure.rs`, `index_cache.rs` |
| Lost CAS response resolution | fresh manifest GET; only if the exact segment descriptor is listed, GET and compare the claimed log bytes | normally +1 GET on this failure path compared with key/sequence-only resolution; no added successful-push requests. Missing/folded evidence remains unknown. Per-attempt nonce and actual frame sizes are computed locally. | `publish.rs::cas_landed` |
| Manifest CAS answered 412 or 409 | the same evidence check before dropping the own segment: a 412 is contention, or a client library retrying a write that already landed (S3 SDK standard mode, GCS uploads with a precondition). The segment is dropped only when the fresh manifest lists neither it nor a checkpoint at or past its seq (a fold drops descriptors); folded or otherwise unproven evidence stays unknown and keeps the segment. A 409 means that another write of the manifest is in progress, perhaps our own first attempt, so an unlisted segment stays too and the outcome is unknown | +1 manifest GET on the 412/409 path only (+1 log GET when our descriptor is listed); successful publishes unchanged | `publish.rs::resolve_refused_cas`, `slot_evidence`, `process_batch`, `publish_compact_classified`, `publish_settings_impl`, `classification.rs::seal_pack_replacement` |
| Push policy (receive-pack, dry-run) | `policy.json` GET (a 404 is free) after ingest; the host baseline (`[policy] baseline`) is parsed at startup and held in memory | 1, unchanged by a baseline: 0 extra. A dry-run of a policy with a force check also does an object sync: 0 extra with local packs, else the pack set | `policy.rs::load`, `smart.rs`, `settings.rs` |
| Settings publish (D24) | refs sync (conditional GET) → log slot PUT → manifest CAS; readers pay nothing extra (settings ride inline on the manifest) | 3 rounds; read: 0 | `publish.rs::publish_settings_impl` |
| Lease acquire | 1 GET → 1 CAS put (or 1 Create when absent) | 2; a 412 adds 1 GET (failure path only) to tell our own landed write from a lost race; a heartbeat that finds an earlier heartbeat of unknown outcome there adds 1 CAS put; a release that gets a 412 adds 1 GET, and 1 delete if such a heartbeat is there | `coord.rs::try_acquire`, `LeaseGuard::heartbeat`, `delete_own` |
| Publish, local commit (2026-08-23) | unchanged in round trips: after the manifest CAS the ref txns are applied to the local copy **before** the new manifest version is advertised, both under `sync_mutex` (the refs phase of every sync); the reverse order let a reader cache the old refs under the new version, and without the lock a concurrent sync replayed the same entry (two `update-ref`, a lock collision). A landed CAS is answered `ok` whatever the local apply does — the next sync replays (one conditional GET that then returns 200, no extra write). | 0 extra | `publish.rs::process_batch` |
| Repository listing (`/api/v1/owners*`, `/services/api/owners*`, maintainer/bridge passes) | 0 within `LIST_TTL` (30 s, per instance); else delimited `repos/` → (delimited `repos/<o>/` ∥ owners) → (GET `manifest.pb` ∥ repos): 3 rounds | 1 + owners + repos; each deleted entry counts as a repo | `registry.rs::list` |
| Repository create | `Create` of `manifest.pb`; for a deleted name: refused `Create` → GET → CAS | 1; deleted name: 3; with `n` objects left after a stop, also the removal and 1 GET. An open handle: 1 conditional GET | `registry.rs::create` |
| Repository delete (`n` objects) | GET → CAS (deleted entry) → GET → LIST → `n` × DELETE → LIST → CAS (empty list) | 6 + `n`; a check that does not match: 1 GET; a repeat after a stop omits the first CAS | `registry/delete.rs` |
| Policy read or write, LFS batch, upload and download over HTTP | freshness GET → the present requests | +1 conditional GET (0 within `wal.freshness_ttl`) | `policy.rs`, `lfs.rs` |
| Bundle removal (2026-09-11) | v2 capabilities and narrated fetch: removed optional list GET (1 → 0 extra); maintenance no longer reads/CASes a bundle list; direct import no longer composes a wrapper or reads/CASes a bundle list | no new store requests; checkpoint and push budgets unchanged | `smart.rs`, `maintain.rs`, `import_direct.rs` |
| Canonical checkpoint publication | unchanged: freshness → content-addressed refs PUT ∥ attempt-specific metadata PUT → manifest CAS | 4 healthy requests; equality verification GET only after immutable Create conflict | `checkpoint.rs`, `snapshots.rs` |
| Publish with an absent-blob record | same depth as a push: the record PUT joins the pack ∥ idx ∥ log round | equal record: 5 (0 extra); changed record: 6 (+1 PUT); cold handle: +1 record GET in `load_absent`; an index GET only for a pack that landed after the captured manifest and is not local. Compaction publish: +1 record GET when cold, +1 PUT before the log claim only if the pack brings a named blob. Repositories without a record: 0 extra. The comparison of the contents rule uses the manifest of the attempt: 0 extra | `absent.rs`, `publish.rs::process_batch` |
| Filtered push (repository with an absent-blob record or a contents rule) | depth of a push: freshness GET → policy GET → record PUT ∥ pack ∥ idx ∥ log → manifest CAS | warm handle: 6 with an equal record (the count of a push without a record, which also reads the policy), 7 with a changed record; +1 record GET for a cold handle. An attempt that loses against another push adds 15: log DELETE, 4 GETs for the state and the pack of the other push, 3 GETs for the new calculation (manifest, record, policy), 4 PUTs, 2 HEADs for the pack that is already there, 1 CAS. If a live pack is not on the host, the push syncs again: +1 conditional GET and the download of the missing packs for each repeat, at most 9 repeats for each read of the state (one read before the upload and one in each attempt). No LIST. With a contents rule: 6, and 7 if the push has a new refused content | `guarded_push.rs` |
| Marks for unused contents | a mark request publishes as a push without a pack; the PUT of the marks file comes before the manifest CAS | warm handle: a mark request 6, and 5 with equal marks; +1 GET for a cold list of marks. `git push` in a repository with marks: 0 extra if the marks stay, +1 PUT if some of them go. An equal content fetch in a repository with a state number also writes the manifest: 6. Repositories without marks and without a state number: 0 extra. No LIST | `unused_contents.rs`, `unused.rs`, `base_rebuild.rs::touch_content_state` |
| Delete of unused contents (`delete-unused`) | acquire lease → captured refs → full sync → each output publishes additively → search for older packs with a deleted content → final seal (record PUT → marks PUT → log PUT → manifest CAS) | the requests of the conserving lifecycle; also 1 LIST of `wal/`, 1 index HEAD and 1 index GET for each pack that no manifest names and for each retired pack without an end time, 1 record PUT, and 1 marks PUT if marks stay. A change of the repository repeats the search and the seal. Only a maintenance task; no change to push or read budgets | `delete_unused.rs`, `content_delete.rs`, `expiry.rs::packs_to_expire` |
| End of retired packs (`expire-packs`) | manifest CAS with the tombstones → DELETE of the objects → HEAD of each object key → manifest CAS | no CAS without a change; 1 LIST of `wal/` if a pack is already gone, and 1 LIST with a record, with 1 index HEAD and 1 index GET for each pack that no manifest names. Only a maintenance task | `expiry.rs::expire_packs` |
| Orphan log slot (failure path only) | +1 fresh manifest GET, +HEAD per probe, +Create at next seq | — | `publish.rs::claim_log_slot` |
| Configured store retries (failure path only) | healthy calls remain one attempt; a GCS or S3 read that fails with a transient error repeats with jitter, and a GCS read that breaks in its body continues from the bytes received; writes do not use the setting: S3 makes at most 3 attempts for each, and repeats a delete only after an answer of the service; after a lost answer, the delete of a repository adds 1 GET for the manifest and perhaps 1 CAS, or 1 LIST and 1 delete for an object that is still there; a GCS upload keeps the policy of its client library, a GCS delete or compose makes one attempt | up to `store.max_retries` extra attempts for each read; no new healthy-path requests or CAS objects | `gcs.rs`, `s3.rs`, `registry/delete.rs` |

`healthy_request_round_trip_budgets` in `crates/walgit-server/tests/sim.rs` pins the healthy MemoryStore
counts at push **5**, warm refs **1**, cold refs with one tail segment **2**, and checkpoint **4**. Cold open used to spend an
extra unconditional manifest GET (3 requests, 3 sequential rounds); it now applies the manifest it already
fetched directly (2 requests, 2 rounds). `claim_log_slot`, `cas_landed`, and `put_immutable_create` add probes
only after Create/CAS failure, so the measured happy-path counts remain unchanged.
`absent_record_round_trip_budgets` pins a publish with an absent-blob record, counted from its freshness GET:
equal record **5**, changed record **6**, equal record on a handle that has the packs but not the record **6**.
`the_rule_needs_no_request_of_its_own` in `crates/walgit-server/tests/content_rule.rs` pins a push with a contents rule
at **6**, and at **7** with a new refused content.
`the_marks_need_few_requests` in `crates/walgit-server/tests/unused_contents.rs` pins a mark request at **6**, an equal
one at **5**, and a `git push` with its request for the refs at **7**, or at **8** if some marks go.

Keep this table current; when you change a protocol, update the row and put the before/after depth in the
commit message. The sim harness can enforce it: `FaultStore::stats().ops` counts exact store requests per
link, so a scenario can assert "a push on a healthy link is ≤ N requests" as a regression test.

## 3. Rules of thumb
- **Depth before count.** Two PUTs in parallel cost one round trip; the same two in sequence cost two.
  `tokio::join!` independent writes; never `await` uploads one after the other.
- **Let the conditional write be the read.** `PutMode::Create` → 412 *is* "it exists"; `Update(v)` → 412 *is*
  "someone moved it" and GCS tells you the current generation. Don't GET to decide what a conditional write will
  tell you for free.
- **Verification goes on the failure path.** e.g. `put_immutable_create` HEADs only after a 412; `cas_landed`
  re-reads the manifest only after a non-412 error. The happy path must not pay for rare cases.
- **Carry state in the object you already fetch.** The manifest is the one GET every request makes: anything a
  reader needs at refs level (pack set + side-file inventory, checkpoint pointer, log segments, revision, writer)
  belongs in it, so no second request is needed to know *what* to fetch.
- **Re-use version tokens you hold.** After a CAS success you have the new generation: don't re-GET to learn it.
  After a 412 you may have `current`: skip the GET when the store provides it.
- **Batch at the CAS.** The single-flight publisher (group commit, `wal.batch_window`) turns N concurrent pushes
  into one log PUT + one CAS. The push broker makes one writer per hot repo so 412s stop being the common case.
- **Never pay per ref or per pack on a hot path.** O(1) manifest, O(k) resolve; pack data by range, never by
  "download and see".
- **Immutable means cache forever**, on every layer (process LRU, bucket `cache/api/v1`, HTTP `immutable`).
  One instance computing something all instances need = a shared-cache write, not N recomputations.
- **Jitter every retry** that targets a shared CAS'd object; a synchronized retry storm is a self-inflicted
  serialization on the 1 write/s object.
- **Measure, don't guess**: `walgit-traces` shows the store span tree per request (count + critical path);
  sim `Stats::ops` gives exact counts; the measurement table holds the numbers.

## 4. Anti-patterns seen (don't reintroduce)
- HEAD/GET "to be safe" before a PUT that is conditional anyway.
- Sequential `.await` on independent uploads.
- Re-sync (GET) after a CAS success to "refresh".
- LIST to find the latest checkpoint/segment (the manifest knows).
- An undelimited LIST over `repos/` to enumerate repositories: it walks every object in the bucket (122 k keys, 8–9 s,
  GCS deadline retries on the broker, 2026-08-22). Enumerate *prefixes* (`list_prefixes`), probe manifests, cache.
- Fixing a liveness bug by adding a wait or a probe to the *happy* path.
- A retry loop without backoff+jitter on `manifest.pb`.

## 5. Checklist for a protocol change (paste into the PR/commit)
- Depth/requests before → after for each affected row in §2.
- What moved to the failure path, and how often that path runs (measured or reasoned).
- Which CAS'd object's write rate changes.
- Sim scenario(s) covering the new failure mode; `Stats::ops` budget assertion if the hot path changed.
