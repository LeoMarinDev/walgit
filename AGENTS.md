# walgit — architecture and operating manual for contributors (humans and agents)

Context: **everyone, first.** Read this before touching the repository: the constraints the design answers
(§1), how the WAL works (§2), the principles a PR is judged against (§3), every design decision in force (§4),
and the working rules (§5). Reading order starts at `GOAL.md`; §0 maps every other document.

> **No backwards compatibility (pre-1.0).** We owe nothing to previous shapes of this system. Do not keep
> aliases, fallbacks, shims, deprecated routes, old config keys, old proto fields or migration code. When a
> decision changes the shape, **delete the old shape in the same change**: routes, clients, tests, docs, config
> keys. Data in the bucket is the one exception — WAL/manifest/log formats stay append-only and replayable,
> because the bucket is the repository; everything else is disposable. If you find yourself writing "still
> accepted for …" or "legacy", stop and remove the thing instead.

walgit serves git over smart HTTP (v0/v2), receive-pack, upload-pack, LFS and a browsing web UI,
written in Rust, from disposable hosts whose only durable state is an object-store bucket. The reference workload
it was built against is a 57 GiB / 73 M-object / 1.4 M-commit / 466 k-ref monorepo with LFS, served from
machines whose "disk" is 20 GiB of tmpfs, next to a long tail of small repositories. The design follows Cursor's
*Git at any scale* (Continuity); `README.md` tells the story, this file keeps the rules.

## 0. Document map (one home per fact — link, don't duplicate)

| Doc | Who / when to read it |
|---|---|
| `GOAL.md` | Everyone, first. What walgit is for, the acceptance table, what we do not optimise for. |
| `AGENTS.md` (this) | Everyone. Constraints §1, WAL §2, principles §3, decisions §4, working rules §5. |
| `README.md` | The introduction: why (the Cursor lineage), what it does, how it works briefly, running it, invariants. |
| `docs/PACKFILE_URI_DESIGN.md` | Anyone implementing pack groups, proofs, lifecycle, or negotiated delivery. Design target; later layers require separate implementation and evidence. |
| `docs/PACKFILE_MIGRATION.md` | Bundle removal, saved settings, writer cutover, clients and rollout gates. |
| `docs/spec/README.md` | Bounded models, contract identifiers, result semantics, code/test map and remaining verification gaps. |
| `docs/ROUNDTRIPS.md` | **Anyone touching a protocol that talks to the bucket** (publish, sync, checkpoints, compaction/leases, remote reader, store backends). Round trips are the cost model; correct is not sufficient. |
| `docs/POLICY.md` | Anyone touching receive-pack authorization or writing a repo policy. Normative rule language. |
| `docs/LFS.md` | Anyone touching LFS (`lfs.rs`, `lfs_upstream.rs`) or importing a repository whose LFS history lives elsewhere. |
| `docs/INTEGRITY.md` | Anyone touching import, the maintainer's `fsck`/`repair` units, or seeing `connectivity: missing object` on a push. |
| `docs/EVENTS.md` | Anyone changing WAL-derived ref events, the webhook bridge, consumer semantics or event cursors. |
| `docs/CONTRACT.md` | When you touch a crate boundary. The cross-crate contract; *extend, don't rename*; code wins where they differ. |
| `docs/reference/cursor-git-at-any-scale.md` | The source design, verbatim. Read once before touching WAL/publish/sync/placement. |
| `web/API.md` | UI/SDK authors and anyone changing `web/*.rs`. Wire contract, caching rules, SSE envelope, tasks, prefix-first lanes. |
| `web/sdk/README.md` | Users of `repos.js`. |
| `web/README.md` | Frontend engineers changing the React SPA, Vite build, SDK adapter, static assets, loading states. |
| `walgit.example.toml` | Every config key with its default and a comment. Change it with the code. |
| `walgit.standalone.toml` | The one-machine shape: `walgit-server --config walgit.standalone.toml` → `https://walgit.localhost:8080/`. |
| `deploy/nginx.conf.example` | An optional nginx in front; documents the `X-Accel-Redirect` byte-offload contract. |
| `Containerfile`, `flake.nix` | An OCI image; a Nix package, image and devshell. |
| `tests/content-rule/` | Container tests of the content rule with a real S3 store, an SSH server and TLS. `run.sh` starts and removes everything. |

---

## 1. Constraints we design for

### 1.1 The machine: small, ephemeral, shared-nothing
- Assume an instance of **a few vCPU and tens of GiB of memory where the disk *is* that memory** (tmpfs).
  `cache.max_bytes` (default 20 GiB) is the budget for everything on disk. A monorepo's base pack alone can be
  30+ GB: **it cannot be materialized there, ever.** A host with a real SSD (`cache.mode = "disk"`) is the
  exception, placed by configuration, not the rule.
- **Instances are ephemeral and shared-nothing**: no stable identity, no node-to-node networking, no gossip.
  Explicit placement (D30) decides which hosts perform a repository's object work; refs-level reads remain
  available everywhere, including during a deploy.
- **CPU may be throttled between requests** on serverless platforms; background work there must be bounded
  (`wal.prefetch_max_bytes`).
- **Object store facts**: ~60–80 ms per GET, ~100 MB/s per connection (stripe for more), conditional GET ~15 ms;
  same-object overwrite is serialized (~1 write/s) — a single CAS'd object is a throughput cap.
- Operations that need real disk or hours of CPU (a full `repack -adb` of a monorepo) run on a host with an SSD using the same binary and the same WAL/lease protocol (`walgit compact
  --base`, `walgit import`, the `maintain` role with `maintenance.disk = "ssd"`).

### 1.2 What follows
- **Never fully materialize a big repo on a small instance.** Serve from the parts that fit: refs from the WAL
  (ref snapshot + log tail), pack *indexes* + bitmaps + commit-graph locally, pack *data* by range read from the
  bucket (remote reader) or a read-only bucket mount, recent small packs locally. Negotiated reusable packs are the static delivery target; during the removal phase clone/fetch
  use dynamic upload-pack, subject to the existing bounded serving/placement limits.
- **An instance must become useful in seconds**, cold: refs in < 1 s (one manifest GET + snapshot + tail),
  objects for the web UI within the first request (remote reader), fetch remainders from local small packs.
- **Everything an instance computes that is immutable is cached for everyone**: in-process LRU and, where a
  second instance would otherwise recompute, the bucket itself (`cache/api/v1/*.json`). Wiping every instance
  loses nothing but warmth.
- **No silent waiting.** Long work is a *task* (id, log, lock, attachable stream) and is narrated to the
  client: SSE envelope for the web UI, sideband band-2 lines for git. "Cloning into… and then nothing" is a bug.

### 1.3 Security contract (`Config::validate` fails closed)
- Three auth modes (`server.auth.mode`): **`none`** (everyone is `anon` with write and admin — `validate` refuses unless `server.listen` is loopback),
  **`token`** (static tokens from the config, as `Authorization: Bearer` or an HTTP Basic password), **`oidc`**
  (any OpenID Connect issuer via discovery). In `oidc` mode `anonymous_read` must be false and an allowlist
  (`allowed_domains`/`allowed_emails`) must exist; three credentials are accepted — an ID token from the issuer
  (RS256/ES256, `iss`, `exp`, `aud` ∈ `audiences` ∪ {`oauth_client_id`}, `email_verified`), a **walgit access
  token** (`wgt_…`, HMAC-signed with `session_secret`, minted at `/_auth/tokens` by a signed-in browser, stateless,
  `access_token_ttl`; rotating the secret revokes all), and the HMAC **session cookie** set by `/_auth/login` →
  issuer → `/_auth/callback`. Static `tokens` work in `oidc` mode too (robots). Every path ends in the same
  allowlist and `write_domains`.
- Open at the application (no credential): `/healthz`, `/readyz`, `/repos.js`, `/repos.mjs`, `/_auth/*` (the
  sign-in flow itself) and **`/services/public/*`** (data-free; today `install.sh` + `ca.pem`; everything else
  under it 404; never reads repo data or takes a bearer — test `public_lane_serves_only_the_installer_without_auth`).
- **The server answers an invalid/expired credential with a real 401** — that is what makes git `erase` it from
  its helpers and ask again; the friendly 200 + in-band ERR is reserved for failures a retry cannot fix (account
  not allowed, verifier down). A 200 leaves git re-storing a dead token for its cache's lifetime.
- **An edge announces what it took over, per request, in `X-Walgit-Capabilities`** (D39): `client-authorization`
  (the client's bearer travels in `X-Walgit-Authorization`; `Authorization` is the hop's own credential and is
  never read as the client's) and `accel-redirect` (static bytes by `X-Accel-Redirect`, honoured only when
  `server.accel_redirect = true` **and the TCP peer is loopback**). Hit directly, nothing is assumed.
- **The installer** (`crates/walgit-server/src/setup.rs`, POSIX sh, idempotent): git ≥ 2.46 + curl; pins a
  self-signed host's CA; takes the token from `$WALGIT_TOKEN`, an already stored one, or the terminal (no terminal:
  exit 2 with the two things to do); writes `~/.config/git/<host>-token` (0600) and the credential helper
  `<host>-credential-helper` (`get` → `authtype=Bearer`; `store` keeps what git hands it; `erase` on a 401 deletes
  the token and names `/_auth/tokens`); sets exactly `credential.https://<host>.helper` = `""` then ours,
  `fetch.uriProtocols https`; self-tests
  (`/api/v1/me`, or `ls-remote` of `?repo=`). Recipes come from one place (`setup::Recipes`,
  `/services/setup.json`); the Clone menu, API page, overview and git error help render them.
- **Host to host**: a front that forwards pushes to a broker presents `wal.push_broker_token` (or
  `WALGIT_BROKER_TOKEN`); the broker lists it in `tokens` and its principal in `trusted_forwarders`, so the end
  user travels in `X-Walgit-Principal`.
- **A remote that a caller names** is contacted only through `walgit_git::remote_access` (D51). Each resolved address
  must be public, or the host must be in `content_fetch.private_hosts` (host-only, empty by default; only such a host
  can use `http`). `git` and `ssh` get the checked addresses and ask no resolver again. A redirect is an error, and a
  proxy has no effect. A credential is never in an argument, a log line, an error or a `Debug` output.
- **The error of a task** (`JoinError`) goes through `walgit_git::stop::task_failed`, so a client never gets the text
  of a panic. The log has the full cause.
- Tests never write the user's global git config (private `GIT_CONFIG_GLOBAL`, `tests/lib-auth.sh`).

### 1.4 Requirements (the bar)
- Full git surface: smart HTTP v0/v2, ls-refs with prefixes, fetch with filter/shallow/deepen/sideband-all,
  receive-pack (atomic, delete, tags, push options, report-status-v2),
  LFS batch/basic transfer, `<owner>/<repo>` namespaces. Every read on every instance is as fresh as a fetch:
  push acknowledged ⇒ the next request anywhere sees it.
- Cost must not scale with ref count on any hot path (O(1) `refs`, O(k) `resolve`, paged ref lists, prefix
  filtered advertisements) nor with pack size on a too-small instance.
- Target: large clones negotiate proven reusable packs plus the uncovered graph. The removal phase keeps
  ordinary dynamic transfer; it does not implement or certify this acceleration.
- Acceptance for the monorepo: cold instance serves `info/refs`/ls-refs/web `refs` in < 1 s; web UI renders
  main's tree/blob/commits without packs on disk; `git clone` + `git fetch` work against a tmpfs
  host; `clone --filter=blob:none --depth=1 --sparse --single-branch` in seconds (reference: 2075 s → 8 s).

---

## 2. The WAL — source of truth, and how we squeeze value out of it

### 2.1 Objects and the commit point (`repos/<owner>/<repo>/…`)
`manifest.pb` is directly below the name. Each other object of a repository with a storage ID is in
`repos/<owner>/<repo>/storage/<id>/` (D71). A repository from before D71 has all its objects below the name.
| Object | Role |
|---|---|
| `manifest.pb` | Tiny, **CAS-rewritten**: `head_seq`, live pack set `PackRef[]` (checksum, sizes, tier, has_rev/bitmap), log segments, checkpoint pointer, settings inline, `revision`, `updated_at`. **The linearization point.** Nothing is visible before its CAS; everything after is idempotent and replayable. |
| `log/<first_seq>.pb` | Immutable, uvarint-framed `LogEntry` frames: PUSH / REF_UPDATE (ref transaction + pack pointer), COMPACT (new pack, `supersedes[]`), CHECKPOINT, SETTINGS. Strictly increasing `seq`. One small object per publish batch. |
| `wal/<checksum>.pack/.idx/.rev/.bitmap/.commit-graph` | Immutable packs, content-addressed by pack checksum: push packs (tier 0), compaction outputs (tier 1), the base (tier 2, bitmap'd), plus the side-files a reader needs. |
| `checkpoints/<seq>/checkpoint.pb`, `refs.pb` | Folded state at `seq`: live pack set + full `RefSnapshot`. Cold start = snapshot + tail, never full replay. |
| `leases/<name>.pb` | CAS lease with TTL heartbeat: `compact`. The only cross-instance mutex. |
| `cache/api/v1/<sha1>.json` | Shared render cache of immutable web API answers. |
| `policy.json` | Per-repo push policy (rule language, not on the WAL). `docs/POLICY.md`. Missing = allow-all, except for a host `[policy] baseline`, which applies to every repository as well. |
| `fsck.pb` | Last connectivity audit (`FsckReport`), written by the maintainer's `fsck` unit, consumed by `repair` (`docs/INTEGRITY.md`). Excludes permitted absent blobs (D50). |
| `pack-checks.pb` | Results of the content checks of the live packs and of the last full audit (`PackChecks`). CAS. A new check can make it again (`docs/INTEGRITY.md`, D63). |
| `absent/<sha256>.pb` | Immutable list of the blobs that the repository permits to be absent, with the content ranges and the path list (D50). The manifest names the current one. |
| `unused/<sha256>.pb` | Immutable list of the blobs that no ref needs, with the time of each mark. The manifest names the current one. A mark changes no read. |
| `events/cursor.json` | Durable acknowledged WAL sequence of the events bridge; advanced only after the webhook acknowledged (D32). |
| `lfs/objects/<aa>/<bb>/<oid>` | LFS objects (sha256-addressed, immutable). Missing ones can be read through from `upstream.lfs` and persisted (`docs/LFS.md`). |
Schema `crates/walgit-proto/proto/walgit/v1/wal.proto`; GCS over gRPC, S3 (AWS SDK) and in-memory stores share
one contract suite (`crates/walgit-store/tests/contract.rs`, incl. compose).

### 2.2 Write path
receive-pack (ours, `walgit-git/src/receive.rs`) → index the pack locally (`git index-pack --stdin --fix-thin
--keep --rev-index --threads=0`, `--fsck-objects` when `wal.fsck_objects`) in a per-ingest scratch git dir (a
rejected push leaves nothing behind) → connectivity per config (`spawn_blocking`) → **push policy**
(`docs/POLICY.md`) → `pack PUT ∥ idx PUT ∥ log PUT` → **manifest CAS** (group commit per repo per instance,
`wal.batch_window`) → commit local ref txn → `ok` to the client. On 412: refetch, re-validate every old value
(moved ref ⇒ `ng`), re-seq, retry with jittered backoff. **Who writes (D28): the host that maintains a repo.**
Hosts that maintain nothing may forward receive-pack to a **push broker** (`wal.push_broker_url`) so one warm
writer batches the CAS; fallback to the local path if the broker is down. Publish is CAS-safe, so disjoint writer
sets are correct by construction; the broker is an optimization, never a dependency. Never ACK before the bucket
ACKs. **Upstream follow** (`walgit_server::follow`, D33) is the second writer shape: refs in a repo's `[upstream]
follow` are brought up to `upstream.git`'s by the maintaining host every `maintenance.follow_interval` through the
same ingest → connectivity → fast-forward → `publish_push` path, `principal = upstream`. A publish with a
changed absent-blob record (D50) uploads it beside the pack, and the same CAS names it. **Filtered push**
(`walgit_server::guarded_push`): a push with a new tip to a repository with such a record is indexed in
`<cache.dir>/.push/push-<random>`. Policy, selection by the path list, filter and connectivity walk run there, and
only the filtered pack gets into the serving copy and the bucket. **No pack gets into the serving copy before its
CAS**: each read sees all of `objects/pack`, and a changed contents rule can still refuse the push. A push without
such a record waits in `<cache.dir>/.ingest/pack-<random>`, and the publisher holds its own links there. These steps
see only links to the live packs. Each attempt makes the links again. The walk does not depend on
`wal.check_connectivity`. If another publish changed the record, the push calculates again from the policy step; the
limit is 10 attempts. Receive-pack advertises `no-thin` there, because a thin delta can need an absent base. Upstream
follow refuses such a repository. **Content fetch**
(`walgit_server::content_fetch`, D52) is the third writer shape: it fetches from a remote of the caller in a
private directory and publishes pack, refs and record with one CAS.

### 2.3 Read path — sync levels (`RepoHandle::sync_*`, `walgit-wal/src/handle.rs`, `sync.rs`)
Every request: conditional GET of `manifest.pb` (skippable for `wal.freshness_ttl`) → 304 serve / 200 apply.
| Level | Brings | Used by |
|---|---|---|
| **Refs** | checkpoint `RefSnapshot` + every log entry's ref txn → `packed-refs`. No packs. | `info/refs`, `ls-refs`, web `refs`/`resolve`/overview, read_log |
| **Serve** (`sync()`) | Refs + the pack set as the instance can hold it: tiers < 2 and the **history pack** (D18) local; a tier-2 base as side-files (idx/rev/bitmap/commit-graph layer) + `pack-<sha>.pack` linked into a read-only bucket mount (`cache.store_mount`) or **remote-served** without one; midx over history + base | upload-pack, receive-pack, prewarm |
| **Full** (`sync_full()`) | Refs + every live pack local (striped parallel range downloads); only for repos that fit | base rebuilds (`compact --base`), geometric compaction |
| **Objects** | Serve when the pack set fits `cache.max_bytes`, else Refs + **remote reader** → `ObjectAccess::{Local,Remote}` | web API object endpoints |
Long syncs register as tasks (`materialize`, `remote-index`) and stream progress; pack work runs on the **bulk
runtime** and never takes the refs phase's lock (D19). `check_fits` refuses to pull a pack set that cannot fit
(TooLarge → 503 / pkt ERR with a truthful resource/placement explanation). A cleanup pass each 10 minutes removes the
packs of idle repositories, the oldest object access first: above `cache.max_bytes` in budget mode, above the
watermark in disk mode (D25). The limit is soft, and refs and handles stay (D59).

### 2.4 Getting the most out of the WAL (the strategies)
- **Refs-first everything.** Ref advertisement, peeled tags (`RefUpdate.new_peeled` recorded by the writer so
  replicas advertise `^{}` without objects), web `refs`/`resolve` — all from snapshot + tail, no objects.
- **Remote-served bases + gix fetch engine**: at Serve level with no store mount and a pack set that does not fit,
  tier-2 bases are remote-served (`PackPlan::Remote`: commit-graph layer local, nothing else); `git fetch` then
  runs the gix engine (`upload_gix.rs`): commit-graph walk, tree diff, base objects faulted by range, streamed.
- **Remote reader for too-large repos** (`walgit-wal/src/remote.rs`): pack indexes local, data by 1 MiB range
  reads through a process-wide block LRU (`cache.remote_block_bytes`), incremental inflate, iterative delta
  resolution with a decoded-object LRU. The web API faults exactly the objects a git command will touch into the
  loose store (`web/objects.rs`) and runs unchanged `git` renderers. The same contract test runs with a 1-byte cache.
- **Side-files published with packs**: `.idx`, `.rev`, `.bitmap`, and for tier-2 bases a **split commit-graph
  layer** readers install as their chain base. Every pack writer produces `.rev` (`pack.writeReverseIndex`; git
  ≥ 2.47 on the server); a published pack ≥ 250 k objects without one gets it from the maintainer (`rev-index`
  unit) — without it git rebuilds the reverse index in memory on every `pack-objects` (2.85 s per fetch on a
  60 M-object repository).
- **Checkpoints fold the log** when `wal.snapshot_every_entries` OR `wal.checkpoint_interval` OR
  `wal.checkpoint_tail_bytes` fires — the checkpoint is the unit of serving state. Writing one is refs-level work,
  so each `maintain` host checkpoints its own repositories.
- **Provenance for free**: every push and repack is a log entry; `walgit wal ls|show|materialize --at-seq`.
- **Never LIST on a hot path**; 404s are free; probe, don't list. Immutable objects get
  `Cache-Control: public, max-age=31536000, immutable` + strong ETag + Range everywhere (D10 static contract).

### 2.5 Pack lifecycle (WAL + git), leader by lease
- Assigned maintainers classify committed packs, fold compatible fresh families geometrically, freeze
  buffers by size or settlement, and re-segment by frozen-byte ratios under `leases/compact.pb`.
  Classification and coverage repair do not rewrite ordinary scoped push packs. One unit rewrites all mixed
  packs of its batch. After the seal, it gives a new class to all other captured packs that are not mixed. A due
  fold comes before a classification, and a fold family has all pack kinds of one group and audience (D55).
  Folds incorporate only geometrically comparable buffers; a large buffer does not move merely because enough
  tiny pushes arrived.
- History/blob families and retained indexed objects share one ordinary ODB. Inputs are copied into an
  isolated attempt under `<cache.dir>/_pack-lifecycle/`, with an owned reader pin and process lock.
  Disk-backed inventories preserve indexed objects, including unreachable objects; Git recomputes deltas
  from path-bearing object lists with explicit thread/window-memory limits. Full materialization and
  input/output headroom are required, so large jobs need sufficient disk placement.
- A unit that stops leaves its attempt. A sweep at the start of each maintenance pass and before each new copy
  removes an attempt that no process locks and that no journal of the last 24 hours names (D56).
- Plan/step receipts are disposable progress. A unit resumes the progress of a stopped unit, also if its own
  work is different. A whole cut resumes only a whole cut: it replaces all packs, so it discards the progress
  of a smaller unit. The outcome names the work that the unit did. Outputs publish additively; only the final
  seal retires exact captured inputs, rechecking live descriptors and policy on each CAS attempt. An overlapping
  output checksum stays live. A unit does not publish an output that is already live. After the seal, it
  attaches the side files that the manifest entry of this output lacks. A failure there does not stop the unit.
  Readers retain local files until their guards release. MIDX bitmaps over
  the readable inventory are verified before use, but a failed MIDX write does not stop a unit.
- `walgit compact --base` and `POST …/ops/compact?base=1` store a request for a whole cut in the manifest (D60).
  While a request is open, a whole cut goes before each other unit, on each host that has the lease. The seal
  records the request as served in its own CAS, if its capture includes the request. After an attempt without a
  result, one other due unit goes first, unless the attempt left more progress on this host. A request ends
  without a rebuild after an error that a repeat cannot change, after 3 lost attempts in sequence without
  progress, or after `cancel-base`. A drain and a lost lease do not count.
- Superseded pack records and bucket bytes remain indefinitely for issued downloads; there is no timed GC knob.
  The only exception is a retired pack with an end time (D78).

### 2.5b Self-healing by construction (D22)
Everything the maintainer produces — checkpoints, compactions, integrity work and retention — derives from
(config, WAL state). Each pass performs bounded useful work as a narrated task under the applicable lease.
There are no bundle schedules or separate base-rebuild engine. Missing coverage requests proof repair,
not a full cut; URI delivery remains a separately gated layer.

### 2.6 Packfile delivery target (D42)

[The packfile design](docs/PACKFILE_URI_DESIGN.md) replaces scheduled bundle wrappers with reusable ordinary
packs selected during fetch. Exact current-policy group certificates and captured snapshots must prove every
subtracted root, with complete same-generation dependencies and live checks on every CAS attempt. Metadata
stays outside normal code delivery; retained indexed objects survive maintenance. Static URLs require read
authorization plus exact live/retired membership. Retired downloads expire only at the end time of D78.

The native v2 path delivers proven URI packs for anonymous-read clients; gix/remote engines stay dynamic.
Protected clients retain dynamic fallback pending independent authenticated-client qualification. Discovery
uses `refs.advertise`; v2 mirrors request `server-option=ref-view=all` for complete ordinary refs. Static pack
and index GET/HEAD require read auth and fresh live/retired membership. Never subtract synthetic haves on a
path that does not emit their URLs. See [migration gates](docs/PACKFILE_MIGRATION.md) before changing durable writers.

### 2.7 Tasks, progress, narration (`walgit-wal/src/tasks.rs`, `crates/walgit-server/src/sse.rs`, `smart.rs`)
Any long work = a task: unique id, per-instance log (`GET …/tasks`), `(repo, kind)` lock (a second start joins;
a `base-rebuild` task observes one stored request, so its lock is `(repo, request)`, D60),
replayable packet stream (`GET …/tasks/{id}`). Packets: `notice`, `progress {label,done,total?,unit,percent?}`,
`task`, terminal `result` | `error`. A `summary` has at most 2048 bytes and a log line at most 1024 bytes (D62);
the server log has the full text. Web: any JSON endpoint that cannot answer immediately streams the SSE
envelope when the client accepts `text/event-stream`; fast answers stay plain cacheable JSON. Git: v2 `fetch`
advertises `sideband-all` and narrates on band 2 (`remote: * …`). Startup: `cache.prewarm` repos run a `prewarm`
task; `/readyz` is 503 until done or `prewarm_ready_timeout`. `no-progress` is honoured.

---
## 3. Principles (what a PR is judged against)

One idea: **the bucket is the repository; everything else is a cache or a reader of the log.** Ten consequences.
A change that feels natural on a conventional git host (a table, a queue, a cache server, a webhook from the push
path, a bigger disk) is usually a violation here. A violation means the principle is wrong — amend it with a
decision in §4 — or the PR is; never "fix later".

| # | Principle | The tell in a PR | The question to answer |
|---|---|---|---|
| **I** | **No state outside the object store.** Disk and memory are caches. | A database, Redis, SQLite, a file that must survive a restart, an env var that encodes data. | "If every instance is wiped now, what is lost?" — must be "warmth". |
| **II** | **The manifest CAS is the only commit point.** Immutable objects are never overwritten (`PutMode::Overwrite` only on the manifest, leases, fsck.pb, events/cursor, maintainer heartbeats, render cache). | A second "commit" (a flag file, a list update that makes data visible), an ACK before the bucket's. | "What does a client on another instance see between the PUT and the CAS?" — nothing new. |
| **III** | **Side effects are readers of the WAL, never steps of a write.** Events, mirrors, notifications tail the log from a durable cursor. | A webhook/HTTP call from `receive.rs`, `publish.rs`, `follow.rs`, `smart.rs`. | "If this side effect fails, does the push?" — no. "Is it replayable from the cursor?" — yes. |
| **IV** | **Every read revalidates; there is no eventually.** | A cache that outlives the manifest's generation, a TTL invented for a repo-scoped answer, a read that skips `sync_*`. | "After `push` returns `ok`, can any instance serve the old state?" (`cargo test -p walgit-server --test sim`). |
| **V** | **Serve from the parts that fit; never a bigger box, never a hard-coded host.** | "Just download the pack", a path that assumes the full pack set is local, a hostname in `crates/` or `web/`. | "What happens to this code on a 20 GiB tmpfs with a 32 GB base pack? Which sync level does it need?" |
| **VI** | **Never block the async runtime; bulk bytes never share a lane with the control plane.** | `Command::new(...).output()` or `std::fs` big reads in an `async fn` outside `spawn_blocking`/the bulk runtime; a queued writer on `RepoHandle::rw` from an install path. | "On which thread does this run, and what holds `sync_mutex`/`rw` while it does?" (e2e `blocking_work_in_the_install_path_does_not_stall_requests`). |
| **VII** | **No LIST on a hot path; count the round trips.** | A `.list(` in request handling; a new GET "just to check"; a protocol change without a `docs/ROUNDTRIPS.md` row. | Before/after depth in the commit; the sim asserts request budgets (`FaultStore::stats().ops`). |
| **VIII** | **Standalone first; the edge announces, the app never assumes.** | Reading an `X-Walgit-*` request header without checking `X-Walgit-Capabilities`; a feature only testable behind nginx. | "Does this work on `walgit.standalone.toml` with nothing in front?" |
| **IX** | **No silent waiting.** | A new op that blocks a handler, a loop without a task, a `sleep` a client would wait on. | "Where does the client see this taking time?" — a task kind, a progress packet or a band-2 line. |
| **X** | **Keep walgit small.** Upstream `git` does git things; gix only where measured faster and correct; one config file, one auth story, one SDK; scope is `GOAL.md §4`. Proto append-only. | A new dependency without a why; a reimplementation of something `git` does; an alias/shim/"legacy" branch; a removed proto field. | "Which line of GOAL §4 is this for?" |

---

## 4. Decisions (append, never silently change)

D42 supersedes every bundle-specific runtime statement below, including D2/D9/D11/D17/D19/D21/D22/D24/D26/D29/D41.
Those statements are retained as decision history, not active configuration or implementation guidance.
Unrelated constraints remain in force. The current design target and migration gates are linked in §0.
- **D1** Rust, tokio + axum, HTTP/2 (h2c or ALPN), streaming both ways, gzip request bodies.
- **D2** gix in-process where it is correct and measured; upstream `git` for delta-compressing repack/bitmaps,
  bundle creation, and normal upload-pack. **`git.upload_pack_engine = "auto"` selects stock git wherever it can
  read the packs** (local copies or mount-linked bases); gix handles only a remote-served base. **The gix engine
  never emits thin packs** (`upload_gix.rs`): gix-pack's thin-pack path builds the base pack's whole (offset → oid)
  table per chunk per thread (60 M entries × 44 threads ⇒ 178 GB RSS) and is the only place gix writes an object id
  into a pack (a mid-pack refresh once paired offsets with another pack's table ⇒ a wrong id). The gix pack source
  is a frozen snapshot (`frozen_pack_source`). Reproducer: `walgit-git/tests/upload_gix_scale.rs`.
- **D3** `ObjectStore` trait with CAS version tokens, conditional GET, range, compose; gcs/s3/memory backends.
  `compose` is native on GCS and a multipart `UploadPartCopy` on S3 (`compose_is_native` tells callers which);
  `accel_target` gives an edge a URL (+ bearer on GCS, presigned on S3) to fetch an object itself.
- **D4** protobuf on the wire and in the bucket; schema versioned, append-only.
- **D5** Repo identity `<owner>/<repo>[.git]`, prefix `repos/<o>/<r>/`, creation = CAS create of the manifest.
  The place of the objects and the delete: D71.
- **D6** Manifest CAS is the only commit point. **D7** No node identity, no elections; leases for exclusivity.
- **D8** `walgit.toml` only (+ `WALGIT__` env overrides). **D9** One binary, roles by config (`serve`,
  `maintain`, `events`; `maintain` includes compaction and bundles).
- **D10** One static-serving code path for every immutable byte (ETag/304/If-Range/Range/416/HEAD/immutable;
  UI assets precompressed at build; store objects never compressed at request time).
- **D11** Too-large repos are served, not refused: remote reader for the web API; clones via bundle-uri; refs from
  the WAL. Object work returns 503 when remote objects are disabled or the repository is excluded from this host's
  serving placement (D30).
- **D12** Auth is `none` | `token` | `oidc` (§1.3). `oidc` is generic OpenID Connect through discovery; the
  walgit-issued access token (`wgt_…`, HMAC, stateless, `/_auth/tokens`) is the credential git uses, so no client
  needs a vendor CLI to mint tokens. An edge that wants to do auth itself uses `auth_request /_auth/check`
  (`deploy/nginx.conf.example`).
- **D13** Long work is a task and is narrated (§2.7); no endpoint may block silently.
- **D14** Web toolchain: pnpm + Vite only. The build fails unless the optimized SPA artefacts are present.
- **D15** Repo-scoped API lives at `/{o}/{r}/api/…` (refs, resolve, tree, blob, commits, commit, overview, ops,
  tasks, policy, settings) so the repository prefix determines placement. The browser lane is
  `/{o}/{r}/api-browser/…`; `/api/v1` is non-repository discovery, identity and owner listing. No aliases.
- **D16** Push authorization is a per-repo **rule language** in `policy.json` with its objects (`docs/POLICY.md`).
  Envelope `version` + `groups` + `rules`; `protect` = AND. Empty/missing = anyone with write may move any ref
  (unless the host has a baseline: *host baseline push policy*, below).
- **D17 (historical; superseded by D42)** `bundles.require` refuses only **unbounded** zero-have fetches (no `deepen*`, no `filter`): that is a
  full clone and belongs to bundle-uri. Bounded zero-have fetches (CI's `--depth`/`--filter`) go to upload-pack.
  git never retries a failed bundle download and then falls back to a zero-have fetch; a principal that fetched
  the repo's `bundles/list` within the hour gets **one upload-pack full clone per 6 h** with a loud band-2
  WARNING; everyone else is refused with the truthful message.
- **D18** **History pack**: a tier-2 base is published with a derived `pack-objects --filter=blob:none` pack
  (commits + trees; `PackRef.kind = HISTORY`, `derived_from = <base>`) that every instance keeps as a real local
  pack; blob bytes are all that cross the mount / range reads. Superseded with its base.
- **D19** **The serving runtime is untouchable.** (1) control-plane store objects (manifest, log, checkpoints,
  leases, bundle list, policy, render cache) never share a transport or a permit with bulk bytes (packs, idx,
  side-files, bundles, LFS, ranged reads: their own pools under `store.gcs.bulk_concurrency`); (2) pack
  materialization never runs on the serving runtime (`sync::on_bulk_runtime`) and never queues as a writer on
  `RepoHandle::rw` — the refs phase needs only `sync_mutex`, pack removal is `try_write()` (a queued writer on a
  tokio RwLock blocks every new reader; one 24-minute clone once starved every info/refs for minutes).
- **D20** **One API, two lanes, one SDK**: `/{o}/{r}/api/…` accepts a bearer or the same-origin session;
  `/{o}/{r}/api-browser/…` is the cross-origin browser lane (`credentials: "include"`, CORS only for
  `server.cors_origins`, sign-in popup at `/api-browser/v1/authenticate`). The SDK **`repos.js`**
  (`web/sdk/repos.ts`; IIFE registers `window.repos`, ESM `repos.mjs`) maps the whole surface, picks the lane,
  does the popup dance and unwraps the SSE envelope; served at `/repos.js` (open, so a `<script>` tag can load it).
  **Dogfood rule**: the bundled UI is built on the SDK (`web/src/api.ts` is an adapter); fix the SDK, never fork.
- **D21 (historical; superseded by D42)** **No monthly bundle layer.** git's `creationToken` heuristic never walks past a full bundle; two layers
  of incrementals (daily, hourly) under one full (weekly) is the shape. Incrementals without `chain` list only
  their 2 newest per strategy (the second so a client that read the list a slot ago never 404s mid-chain);
  **`chain = true`** cuts a slot on the strategy's own previous bundle while that is newer than the newest base
  bundle — every slot since the base is wanted and kept, each exactly its delta. **Dailies are chained by
  default**; hourlies stay on the newest daily with 2 kept. `slots::base_for_incremental` is the one place that
  knows either rule.
- **D22 (historical; superseded by D42)** **Bundles are cut on calendar slots, main-only, as-of-slot, with a contiguous chain**
  (the former bundle design): a 6-field UTC cron `schedule` whose fire time *is* the slot; missing full
  slots backfilled oldest-first (`backfill_max`); content is main as of the highest WAL seq with `created_at ≤
  slot`; `creationToken = slot epoch`; prerequisites = tips of the newest `base` bundle at or before the slot;
  retention = `keep` fulls + the chain under them; refs default to `HEAD` + `refs/heads/main` for
  `bundles.main_only` repos (+ `extra_refs`).
- **D23** **An edge is optional and load-bearing only for bytes.** An nginx in front may terminate TLS, cache one
  `auth_request` verdict per credential, route by `/<owner>/<repo>`, and offload static bytes by `X-Accel-Redirect`
  — only when it injects `X-Walgit-Capabilities: accel-redirect`; the app's answer supplies `X-Walgit-Store-Url` /
  `-Authorization` / `-Key` and the edge slices and caches. `deploy/nginx.conf.example` is the reference; nothing
  in `crates/` knows a hostname.
- **D24** **Per-repo settings live in the WAL.** `RepoSettings {toml, revision, author, updated_at, message}` — a
  TOML document restricted to `[maintenance]`, `[packs]`, `[upstream]`, `[refs]`, `[packfile_uri]`, `[contents]`
  (≤ 16 KiB) — is published
  as a `SETTINGS` log entry **and inline on `manifest.pb`** (every refs-level sync sees the effective config at no
  extra round trip). Effective config = host `walgit.toml` ⊕ env ⊕ settings (`Config::with_settings`). Validated at
  publish; invalid = 400, nothing published. Surface: `GET|PUT|DELETE /{o}/{r}/api/settings`, `…/effective`,
  `…/history`; `walgit repo settings show|set|clear|history`. Not in settings: auth, store, server, wal, cache,
  `upstream.token_env` (host-only). `GET …/effective` returns only those sections. PUT/DELETE of settings and of
  `policy.json` require an **admin** principal (`tokens[].admin`, or oidc `admin_emails`/`admin_domains`;
  `mode = none` is admin on loopback). Write is push, not admin.
- **D25** **Two cache modes.** `cache.mode = "budget" | "disk" | "auto"` (auto = disk when `maintenance.disk =
  "ssd"`); in **disk** mode `cache_budget_bytes()` is 0 = unlimited — every repo fully local, never the
  too-large/remote/link path, eviction only under disk pressure (`cache.disk_high_watermark`, idle-oldest first).
  D59 says what an eviction removes and who runs it.
- **D26** **Routing is by repo prefix, nothing else.** Everything whose path starts with `/<owner>/<repo>` (git
  smart HTTP, `.git` suffix, bundles, LFS, `/{o}/{r}/api*`, `/{o}/{r}/settings`, the SPA pages) is one routing
  unit; an edge maps `^/<o>/<r>[./?]` → a host. "Which machine serves a repo" is decidable from the first path
  segments alone (the `Server` header shows it). **D27** Lanes are a segment *after* the repo prefix
  (`/api`, `/api-browser`); the prefix is still the only routing key.
- **D28** **The host that maintains a repo is its writer.** Forwarding receive-pack to a broker
  (`wal.push_broker_url` + `push_broker_token`) is for hosts that maintain nothing. A `maintain` host refuses a push
  for a repo it does not `assigned()` (band-2 line + `ng`). Publish is CAS-safe, so two writer hosts for two
  disjoint repo sets is correct by construction; the broker is an optimisation.
- **D29** **An edge's fallback for a placed repo is read-only and refs-level.** GETs (info/refs, API, UI, bundle
  list, bundles) may fall back to another host; git RPC and LFS writes have no fallback and get **503 +
  `Retry-After: 15`** — a replayed POST either hangs or warms the wrong host while the client sees nothing.
- **D30** **Placement is configured, not inferred.** `[placement] serve / serve_exclude / maintain /
  maintain_exclude` (globs). A host that does not **serve** a repo answers its object work with **503 +
  `Retry-After: 15`** and a pkt-line `ERR walgit: <repo> is served by <host>; retry shortly` *before* any sync;
  refs-level reads stay available everywhere. **maintain** gates the maintainer loop.
  Test: `host_excluded_from_serving_a_repo_refuses_object_work_with_503`.
- **D31** **Draining must not stop serving.** *Phase 1* (SIGTERM): the maintenance loop starts no new unit and
  the running unit is **interrupted at once** (D22 redoes it; a unit too expensive to redo is made resumable —
  `BaseRebuild`) while the instance serves everything normally, `/readyz` 200; bounded 30 s. *Phase 2*:
  `/readyz` 503 + Retry-After, new fetch/push/LFS refused with 503 before any work, in-flight requests get
  `server.drain_timeout`, exit. Test `tests/drain.rs`.
- **D32** **Events are produced from the WAL by one small service, never by the push path** (`docs/EVENTS.md`).
  The **events bridge** (`roles=["events"]`) tails each repo's log from a durable per-repo cursor
  (`events/cursor.json`), converts committed PUSH/REF_UPDATE entries to `ref` events, POSTs each batch to
  `events.webhook_url` (JSON array; `X-Walgit-Delivery` = sha1 of the body; `X-Walgit-Signature: sha256=<HMAC>`
  when `webhook_secret` is set), advances the cursor: published iff durable, a crash loses nothing, lag =
  `head_seq − cursor`. Writers and the WAL crate contain no event code. Wake-ups: `POST /_events/notify` from a
  bucket notification (at-least-once) + a periodic sweep as backstop. Dedup key `(repo, seq, ref_name)`.
- **D33** **A repository's refs can follow an upstream git host, through the WAL, by its maintainer.**
  `[upstream] follow = ["refs/heads/main"]` (needs `upstream.git`; `upstream.token_env` names the env var with the
  token) makes the maintaining host fetch the delta every `maintenance.follow_interval` and publish it as an
  ordinary PUSH entry (`principal = upstream`), fast-forward only; policy is not evaluated (follow is
  configuration). Its own loop, never a unit of the priority loop. `walgit mirror` is the same operation from a
  host without the repo local, pushing over HTTP.
- **D39** **walgit is a standalone program; any deployment is packaging.** `walgit-server --config x.toml` (a thin
  bin = `walgit serve`; `walgit` with no subcommand serves too) works on one machine against one bucket with
  nothing in front of it. (1) **TLS in-process** — `[server.tls] mode = off | self_signed | files`; self-signed
  certs are generated once under `<cache.dir>/tls/`, published at `/services/public/ca.pem`, pinned for git by the
  installer. (2) **Everything an upstream might take over is announced by the upstream, per request, in
  `X-Walgit-Capabilities`** — never assumed. (3) `cache.dir` defaults to `/tmp/walgit`. (4) A missing `--config`
  file is fatal (exit 2); `--config /dev/null` is the explicit defaults+env form. (5) The credential helper and
  token file are host-derived (`<host>-credential-helper`, `<host>-token`) so two walgit hosts coexist on one machine.
- **D41 (historical; superseded by D42)** **Bundles: chained dailies, a clone list and a catch-up list, the chain through the weekly.** Dailies
  are cut on their predecessor (`chain = true`, default), hourlies on the newest daily (2 kept); at the tie between
  Sunday's daily and the weekly the chain continues through its own link, so Monday's daily has the weekly's tips
  as prerequisites without being cut on it; retention keeps the chain under every kept full. `bundles/list` (fulls
  + chain) is for clones, **`bundles/catchup`** (no fulls) is what recipes record in `fetch.bundleURI`. Measured: a
  catch-up is exactly the slots missed; for a client fetching several times a day, upload-pack's thin pack is
  smaller than an hourly bundle — bundles pay off for fresh clones and far-behind clients.

- **D42 (2026-09-11): Replace bundle runtime with negotiated reusable packs, in reviewed stages.**
  Migration: remove bundle crate/command/routes/protocol/schedules/config/cache/recipes now;
  ordinary dynamic clone/fetch remain. [PACKFILE_URI_DESIGN.md](docs/PACKFILE_URI_DESIGN.md) is the replacement
  target, not a claim that its later layers are wired. Independent code/meta groups, conserving history/blob
  lifecycle, exact captured coverage/dependencies, CAS revalidation and authenticated live/retired membership
  gate static emission. Retired URI records/bytes have no time or count cap, except for D78. All engines must either deliver
  selected URLs or avoid synthetic subtraction. Protected stock clients retain dynamic fallback until a
  distributable authenticated client is independently verified. Durable protobuf numbers/messages remain
  append-only/replayable; old bundle runtime objects are not read/written. Host config and new settings reject
  obsolete bundle keys. A durable-only settings transition may explicitly remove the obsolete bundle table,
  warn and preserve supported overrides/raw history; it must never invent a wider ref/packing policy.
  [PACKFILE_MIGRATION.md](docs/PACKFILE_MIGRATION.md) defines compatible-writer rollout and evidence gates;
  no bucket deletion is part of this change. D42 overrides bundle-specific parts of earlier decisions only.

- **D43 (2026-09-11): Coverage and retirement authority lives in the manifest.** Named packing groups and
  advertisement selectors are independent policies; group kinds grant no access. Canonical content-addressed
  ref snapshots bind certificates to an exact captured generation. Every classification/compaction CAS checks
  current policy, live members and same-generation dependencies; stale certificates lose eligibility without
  deleting their objects. Retired checksums remain recorded indefinitely. Checkpoint metadata uses unique
  attempt keys and commits the exact refs key; old checkpoints resolve their original committed descriptor.
  Producers capture manifest, CAS token, refs and validated settings coherently. Invalid saved packing policy
  fails coverage capture instead of substituting host defaults. Stop incompatible writers before the new
  writer runs: older binaries do not enforce format-version fencing. This foundation alone does not emit URLs
  or prove object conservation; those require the lifecycle and transport layers described in D42.

- **D44 (2026-09-11): One pack lifecycle configuration replaces compaction knobs.** `[packs]` owns
  geometric factor/count/proportional bytes/age, minimum two fold inputs, size/settlement freeze, frozen-share
  and re-segmentation ratios, target segment size, and bounded delta-search resources. The default 2 GiB is
  a Git target, not an absolute bound on an oversized object. Resolve an explicit CPU-bounded thread count
  and divide the host-clamped whole-operation window-memory budget before invoking Git. Native Git is the
  only producer, so there is no engine selector. GNU sort/comm are runtime dependencies. Classification and
  proof repair stay separate from expensive re-segmentation; a missing certificate does not justify a cut.
  Host/new settings reject `[compaction]`. Saved bucket records alone may map enabled/factor/count/lease
  fields and omit the old Git-only engine; any saved flat trigger or retention timeout disables pack work
  with an explicit warning until an administrator rewrites settings. Conflicting old/new sections fail;
  other overrides and raw history survive. Ordinary serving remains available. This supersedes older
  compaction-configuration and timed pack-retention guidance, while lifecycle and URI evidence gates in
  D42/D43 remain required. [Migration details](docs/PACKFILE_MIGRATION.md).

- **D45 (2026-09-12): Conserving maintenance uses one staged lifecycle.** The current §2.5
  supersedes the single-base rebuild and separate geometric producer descriptions in D18/D31.
  Existing derived history packs remain readable durable data. New grouped history is authoritative,
  not a disposable accelerator. Preserve the full indexed input set through retained families,
  commit outputs additively, and retire exact inputs only at the final manifest CAS. Verify local
  MIDX/bitmap identity and traversal; remote engines retain ordinary traversal when pack bytes are
  absent. Shared code/meta objects may occupy one physical checksum with both memberships; code
  eligibility still requires exact code-group proof. Scratch receipts and locks cannot establish
  durable authority. This layer does not certify negotiated delivery, protected clients, model
  refinement, or large-repository resource/performance acceptance.

- **D46 (2026-09-12): Native URI delivery and discovery have separate gates.** Normal discovery uses
  `refs.advertise`; explicit v2 `ref-view=all` preserves mirror/backup access to ordinary auxiliary refs.
  Receive-pack remains complete. Only native Git may subtract selected roots; gix and remote dispatch happen
  first and remain dynamic. Selection uses exact captured certificates and one shared three-snapshot budget;
  size/count limits cannot discard required companions. URI encoding is non-thin. Static pack/index routes
  revalidate live/retired membership after ordinary read auth, and protected responses use private caching.
  `packfile-indexes` is an explicit optional wire extension, not proof of authenticated-client compatibility.
  Protected dynamic fallback remains until a distributable client is qualified. No version-label heuristic,
  anonymous exposure of protected packs, `.rev` transfer, arbitrary-want coverage guess or full-clone refusal
  knob is introduced. Large narrated dynamic clones warn. Scale and model/code mapping gates remain open.

Decision identifiers are stable; gaps in the numbering are intentional.

- **D47 (2026-09-12): Publication evidence and receipts are exact.** A no-op ref submission with no
  new pack reports success at seq 0 without creating history; an empty-ref pack-only push rejects. A
  rejected submission reports rejection for every command. Each immutable log claim carries a fresh
  reserved `walgit.publication_nonce`; exact bytes, not key/sequence alone, resolve a lost CAS reply.
  Missing evidence stays `CommitUnknown`. Buffered forwarding falls back only before delivery;
  ambiguous transport and gateway replies never trigger local replay. Disable broker redirects and
  automatic transport retries. Bounded models and their precise controls run in CI; the
  [code/test map](docs/spec/README.md) records unproved boundaries and remaining corrections.

---

- **D48 (2026-09-12): Cache evidence and readiness.**

Remote index admission verifies index checksum, pack checksum identity and known descriptor size/count,
including reused installed links. Repair installs a fresh inode. A repository-local kernel lock protects
cache names across processes until callers own opened mappings or independent links; blocking workers keep
the lock through cancellation. Temporary names belong to one attempt, and abandoned names are reclaimed
only while holding the lock. This local ownership is disposable cache coordination, never publication
truth. Carry pack readiness only from a proven matching inventory; inherited nonempty caches reconcile on
open, including manifest changes that advance revision without adding a log entry. Small downloads reject
short or oversized bodies. These checks do not replace the required per-CAS closure proof or establish the
full cold-read/resource acceptance gates listed in `docs/spec/README.md`.

- **D49 (2026-09-12; superseded in part by D57): Final retirement re-proves indexed conservation.** Capture manifest/token/refs
  together on every seal attempt, verify the exact current indexes, and merge input/output OID streams
  with one cursor per pack. Every indexed input object must survive in the declared outputs, and every
  current tip must appear in the resulting live inventory before the log claim/CAS. Raw producer admission
  and candidate external-boundary proof remain separate obligations; local loose objects and retired
  download membership cannot justify retirement. See the cost and remaining-evidence rows in the linked docs.

- **D50 (2026-12-23): Absent-blob record.** A repository can permit named blobs to be absent. Manifest field 1001
  names an immutable `absent/<sha256>.pb` with the sorted blob IDs, the content ranges and an ordered path list.
  The manifest then has format version 1001, so a reader without this support refuses the repository instead of
  reporting false corruption. Field and version occur together or not at all; without them the bytes are those
  of version 1. Commits, trees and ref targets are never permitted to be absent. The target
  of an annotated tag, also through more tags, is a ref target. No delete takes a blob of a tree that a ref names (D80).
  Pack, refs and record land in one manifest CAS. An update carries the key it was calculated from: if the key
  moved, also inside one group commit, the request gets `AbsentConflict` and the caller calculates again. Each
  publish path removes from the record the blobs that its new pack brings. `import --direct` and `wal add-pack`
  refuse such a repository.
  A walk by path has no limit in the size of its input: ten trees can have a billion paths. Each such walk gets a
  `walgit_git::stop::StopSignal`, because the drop of a future does not end its `spawn_blocking` closure or the `git`
  that the closure started.

- **D51 (2026-12-23): One checked way to a remote that a caller names.** `remote_access` resolves the host one
  time, refuses it if one address is not public, and pins the checked addresses (`http.curloptResolve`, `HostName`
  with `HostKeyAlias`). A second resolution could give another address. The child gets an empty environment plus a
  fixed list, because a list of variables to remove misses an unknown proxy, trace or agent variable. Its stderr
  becomes a fixed reason and goes nowhere else: the remote controls a part of it and can send a credential back.
  Each command has its own process group, and the deadline or a dropped call kills the group; a kill of `git` alone
  leaves the transport helper with an open connection. Key files are in a private directory that ends with the
  access. A shared lock tells a later process if what it finds there is a leftover. `upstream.git` is
  configuration of a repository administrator and does not use this module.

- **D52 (2026-12-24): Content fetch in two steps.** The first step gets commits and trees with
  `--filter=blob:none` and refuses a remote that sends a blob. The path list then selects the blobs, and the second
  step asks for exactly these IDs. The server names to a remote only commits that came from this remote: a present
  ref can hold a private commit, and a `have` line would show its ID. So the live packs are links in a private
  directory without the refs of the repository. `.promisor` markers beside the links make `git` accept absent
  blobs there; the serving copy gets no marker. The fetch runs as a task, and nothing stops its publish. A host
  refuses a new fetch with 503 from the start of a drain, before it refuses a push, because a fetch can take
  longer than the grace of the drain.

- **D53 (2026-12-24): A late special file gets the check of its tree.** `index-pack --fsck-objects` reads
  `.gitmodules` and `.gitattributes` only if the same pack has a tree that names them. With an absent-blob record,
  the blob can arrive later. The fetch and the filtered push then make one tree for each such blob in a private
  repository and index these trees. The made trees are never in a repository that a walk reads, because they can
  hide an absent tree.

- **D54 (2026-12-25): No hook starts.** Pushed content is only data and never reaches `hooks/` of a serving copy.
  But `update-ref`, `pack-refs` and `fetch` start `reference-transaction` if a file with this name is there, for
  example after a restore of a cache directory. So `git_command` in `walgit-git` is the only place that starts
  `git`, and it gives `-c core.hooksPath=/dev/null` (D61 adds the hooks of the configuration). An argument wins
  over the configuration of the repository and over `GIT_CONFIG_*` of the host, which the follow and the mirror
  replace. Each `init` has an empty `--template=`, so a new repository has no `hooks/`. A test refuses a direct
  start of `git` in production code.

- **D55 (2026-12-25): A due fold comes before a classification.** Each push adds a pack without a class, so a
  planner that classifies first never folds under a constant load, and the pack count grows without a limit. A
  fold family is a group and an audience, for all pack kinds, because a fold writes history and blob packs that
  the next fold must find. A pack without a current class never enters a fold. One unit rewrites all mixed packs
  of its batch, because its cost depends on the pack count and not on the selection. A replacement has at most
  4,096 inputs and 4,096 outputs. The forced path keeps the kind in its key, so that repeated calls end.

- **D56 (2026-12-25): The kernel lock decides about scratch.** A stopped unit left its attempt directory, and a
  later unit that could not resume it wrote its own journal over the only name of that directory. A sweep now
  removes an attempt only if it gets the lock of the attempt and no journal younger than 24 hours names it. It
  reads the journals before it takes a lock, so a resume never finds its attempt busy, and again under the lock.
  The creation of an attempt and the sweep share a lock on the parent directory. A directory that cannot be
  removed does not stop the sweep; the log has the count and the first error. A MIDX is an accelerator, so a
  failed MIDX write never stops a unit before its seal.

- **D57 (2026-12-26): One conservation comparison for each seal.** This supersedes a part of D49: how often a seal
  compares the objects and verifies the indexes. With both in each attempt, the time of an attempt grew with the
  pack count, and a seal could lose all its attempts to the pushes of another host. A seal now merges the input
  and output OID streams one time. Packs are immutable, so the result stays valid while each attempt finds the
  same input and output descriptors in the live manifest; a different or absent descriptor refuses the seal. An
  attempt verifies only the index of a pack that is new or has a changed descriptor since the attempt before. The
  conservation rule of D49 stays, and each attempt still checks every current tip against its resulting live
  inventory. A tip that an earlier attempt found in a pack counts only while the result has this pack.

- **D58 — host baseline push policy (2026-09-30).** `[policy] baseline =
  "<path>"` names one more document in the D16 language, read at startup with the `policy.json` parser and
  validator (unreadable or invalid = no start, `walgit config check` fails) and held in memory (0 store
  requests). **Both apply:** a push is judged against the baseline, then the repository's own `policy.json`,
  and must pass both — the `protect` AND carried across documents, so order only picks the named rule
  (`rejected by baseline rule '<name>'` first). Each document resolves `group:` against its own roster. Not
  "own replaces baseline": the language has no admitting effect, so AND lets a repository add restrictions and
  never lift one, and no per-repo write (nor `PUT` of an empty document) can drop the host's protection;
  exceptions are the operator's. Host-only like auth: not a settings section, same file on every host that
  runs receive-pack. `GET …/policy` stays the repository's document; `GET …/policy/effective` lists the layers;
  dry-run judges after the baseline. The overlapping-bypass check stays per document (`docs/POLICY.md`).
  The filtered push (D50) and the content fetch (D52) are judged in the same way; follow (D33) and the
  import are not.

- **D59 (2026-12-26): The cache cleanup removes packs, not repositories.** No code of the server called
  `evict_idle`, so `cache.max_bytes` limited one repository and never the sum. A loop now runs one pass at the
  start and one each 10 minutes, for every role. Above the target, a pass first deletes directories that no
  request opened since the start, and then the packs and the commit-graph of idle repositories, the oldest
  object access first. Refs, state and handle stay. The next object sync downloads the packs again; a refs sync
  and the prefetch do not.
  - **Soft limit.** The total is the sum of all repository directories, and of the removed directories that a pass
    could not delete; each pass tries them again. A repository stays for at least `cache.evict_idle_after` after
    the start of its last object sync, also above the limit; the pass then writes a warning. A reader that takes
    longer needs a guard or a pin until its last read.
    `cache.max_bytes = 0` in budget mode means "no limit", and no pass runs.
  - **`evict_idle_after` protects web reads.** The web API reads without a pin, because web reads that overlap
    would keep superseded packs without an end. A value of some seconds is thus not safe. A local tree listing
    with a failed read gets `no-store` and no ETag.
  - **Readiness.** `packs_evicted` is in the state file before the first delete, and `packs_ready()` is false
    while it is set. An object sync reads it again under its read guard. A pass only tries its locks (D19).
    A pack without its index is not installed, and an object sync downloads it again.
  - **Waits.** The stop of the server waits for a running pass. A `create` waits for a running
    removal of the same name, and an `open` does not (D71).
  - **A followed repository (D33) keeps its packs** while its rounds come more often than `evict_idle_after`,
    because each round does an object sync for the next fetch.
  - **Size.** A file counts with its length, not with its used blocks: a running download counts with its full
    size, and a hard link counts in each directory. A pack that neither the manifest nor a pending removal names
    can be a push before its publish. In an open repository it counts, no pass removes it, and
    `walgit_cache_unnamed_pack_bytes` shows it. A directory that no request opened goes with all its files, because
    no push of this process can use it.
  - **One process for each `cache.dir`.** The locks are in memory, so a CLI command needs its own `cache.dir`
    while the server runs.

- **D60 (2026-12-26): The manifest has the request for a base rebuild.** `compact` with `base=1` joined a normal
  compaction that ran, and got its result: no rebuild occurred. The request was an argument of one call, so no
  other task, process or host could find it. It is now the record `Manifest.base_rebuild`. The number of a request
  is the manifest revision that stored it. A client gets its number after the CAS and then only observes: it holds
  no `compact` task and no lease while it waits, and its end does not end the request. Without a request, there is
  no record and no added store request.
  - **Served.** The seal of a whole cut sets `served` to the newest request that its capture includes. A request
    after the capture stays open and gets one more rebuild. Requests at the same log head are one request.
  - **Lost attempts.** An error of the store, of the disk or of a Git child, and a process that ends without a
    release of its lease, can go away, so the request stays open. Three of them in sequence without more progress
    end it: a rebuild that always kills its process must not stop the other units without an end. The epoch of the
    lease shows the dead process, so no clock decides. The limit counts attempts, not time. A Git child gives the
    same exit code for a full memory and for some permanent errors, so each failure of a child counts as lost.
  - **Stopped attempts.** A drain, a lost lease and a changed packing policy do not count. After a policy change,
    the first output of the next rebuild revokes the certificates of its inputs. The seal accepts such an input.
  - **Stored error.** At most 2048 bytes, the start and the end of the text: each push and each fetch reads the
    manifest, and a Git child can write 64 KiB of errors.
  - **Answers.** 409 means that nothing is stored: `packs.enabled` is false, or there is no pack. After a store
    error, the write can have landed, so the answer is 500, and a repeat joins the stored request.
  - **Older binary.** It drops the unknown field at its next manifest write. An observer then ends with an error,
    and the client sends the request again. `format_version` stays, because a new one makes each older binary
    refuse the repository.
  - **Rejected.** A waiting place in the task registry: a restart loses it, and a wait for the lease of another
    host needs a guessed limit. A separate object: each plan needs one more GET, and one CAS cannot change two
    objects. A log entry: one more PUT, and one more GET for each reader. The log thus has no history of requests.

- **D61 (2026-12-26): No hook of a configuration starts.** From Git 2.54, the configuration can define a hook
  (`hook.<name>.event`, `hook.<name>.command`), and `core.hooksPath` does not stop it. Git has no setting that
  stops all of them. So `git_command` also gives `-c hook.<event>.enabled=false` for each event of `githooks(5)`.
  Git before 2.98 does not stop hook files with this setting, so both settings stay. Git 2.54 has the new hooks
  and not the switch for an event, so do not use 2.54. A repository that also has `hook.<event>.command` makes
  Git ignore the switch. So `git_command_in` reads `config` and `config.worktree` before each start in a
  repository, and refuses a `hook` section, an include and a `commondir` file. It sets `GIT_DIR`, so Git reads
  the directory that the check read. `git_command` is only for a start without a repository. A race stays: a
  process that can write the file can change it between the check and the start. The check does not read the
  global file, the system file and the `GIT_CONFIG_*` variables of the host. They belong to the operator, and
  `hook.<event>.command` in them still starts a hook. An error names a command without the options that
  `git_command` gives to each start: they are longer than the kept start and would hide the subcommand. For a
  new version of Git, compare `Documentation/githooks.adoc` with `HOOK_EVENTS`.
  - **Rejected.** `git config` for the check: it doubles the time of a start and has the same race. A list of
    permitted keys: it refuses older copies.

- **D62 (2026-12-26): The text of a task record has a limit in bytes.** The number of records and of log lines had
  a limit, and their length had none. One Git child with 300000 bytes of errors made an overview grow from 4 KiB
  to more than 500 KiB. A `summary` now has at most 2048 bytes and a log line at most 1024 bytes. A longer text
  keeps its start and its end: an error names the command first, and Git writes the cause last. The cut is at the
  write (`Progress::notice`, `Tasks::finish`), so the memory, the replay and the streams have the limit too. The
  terminal `error` packet and the line `task finished` in the server log have the full text. The server log has
  the full text of each notice at DEBUG, and of each line of an op also at INFO.
  - **Rejected.** A cut in each reader: a new reader can miss it, and the memory keeps the full text. A limit for
    the error in the outcome: it is not in the overview, and a client that waits needs the full cause.

- **D63 (2026-12-27): A new pack and a failed read start the check of a pack.** Each automatic audit used
  `connectivity=1`, which does not read the content of the files. It found no damaged file, and its clean report
  replaced the finding of a full audit. The WAL entry that adds a pack is now the event: a live pack without a
  record in `pack-checks.pb` is due. The unit `verify-packs` reads the pack and its index from the store, because
  the store is the truth and each disk is a cache. So it needs no local copy. The set of due packs comes from the
  manifest, so a restart or a time without a maintainer loses no event. No timer reads a clean pack again.
  - **End of a finding.** The pack leaves the manifest, or a new check of the same pack is clean. No audit ends it.
  - **Failed read.** A store with its own checksums gives an error or a short body for a damaged object, and no
    wrong bytes. `Prefixed::get` sees each such read of the store client. A task outside of the request reads the
    failed place a second time, and reads `manifest.pb` as a control. Only if the control is good, the record gets
    `unreadable`, and the pack is due until a complete clean read. This finding is separate from `damage`.
  - **Full audit.** Its result has its own record in the same object, because `git fsck` does not name the pack of
    each problem. After a problem, each clean pack is due again.
  - **Own object.** An older binary writes `fsck.pb` again without the new fields. It does not write
    `pack-checks.pb`, so a mixed deploy loses no finding.
  - **Limit.** Wrong bytes with a good status after a clean check give no event. Start `verify-packs` by hand after
    an incident of the store.
  - **Rejected for the check.** The finding in `fsck.pb` until a full audit is clean: the maintenance still finds no
    damaged file. A full `git fsck` after each new pack: it reads all packs again. A check at each download: it
    does not see a linked or a remote pack, and the first request waits for it. `verify-pack` on the local copy: it
    checks the wrong copy. A consumer with a cursor on the WAL: one pack that nobody can read stops all later packs.
  - **Rejected for a failed read.** One marker object for each pack: each pass needs a LIST or one GET for each
    pack. Only the memory of the host: a maintainer on another host never sees it. A log entry for each failure:
    the log grows with each failed request. A write in the request: the request waits, and an outage makes each
    pack due.

- **D64 (2026-12-27): `server.max_concurrent_requests` limits all requests of one server.** The key had a default and a
  comment, and no code read it. A request now takes a place before its handler and keeps it until its response
  body ends. Without a free place it waits up to 5 s, then gets 503 with `Retry-After` as plain text: Git shows
  the body of a refused `info/refs` only for `text/plain`. 0 = no limit. `/healthz`, `/readyz` and `/metrics` need
  no place, so a full server does not look defective. The place comes before the permit of the repository.
  - **Rejected.** A wait without an end: a content fetch can read from the same server, and the two requests
    would wait for each other. An immediate refusal: Git does not repeat a request after 503, so a short peak
    would make commands fail. A limit for connections: one HTTP/2 connection has many requests.

- **D65 (2026-12-27): `server.request_timeout` limits the time without progress.** The key had a default, and no code
  read it. Progress is a frame of the request body or of the response body, and the two bodies have one clock,
  because the response of a push is silent during its upload. A long clone or push thus continues. A task holds the
  timer, because hyper does not poll the response of a client that does not read. At the limit, the server drops
  the handler and the two bodies: 504 before the response, a broken response after its start. A push can still
  commit, so no text says that it failed. 0 = no limit.
  - **Rejected.** A limit for the total time: it stops a long clone. A limit until the response starts: a fetch
    sends its head early. The timeout layers of `tower-http`: one clock for each body, and a timer that needs a poll.

- **D66 (2026-12-28): A push sends a heartbeat after its upload.** The index, the checks and the publish had no
  output, so `server.request_timeout` (D65) could end a correct push. With side-band, the server now sends the
  empty packet `0005\x01` on band 1 every 5 s, as `git receive-pack` does (`receive.keepAlive`). The client shows
  nothing. It starts at the end of the upload, so an upload that hangs still reaches the limit. It ends after
  24 h, so a check that hangs also reaches the limit. Without side-band, there is no channel for it.
  - **Rejected.** A text on band 2: a line for the user every 5 s, also with `--quiet`. A heartbeat during the
    upload: it hides an upload that hangs. A reset of the clock without a byte: a proxy still sees silence.

- **D67 (2026-12-28): The server resets the connection of a client that does not read.** D65 ends the work of such a
  request, but hyper then waited for the full socket without an end. `WriteLimit` is around each accepted
  `TcpStream`, below TLS, so it covers HTTP/1.1, HTTP/2 and TLS. Its timer runs only while the socket accepts no
  byte, for `server.request_timeout`. A slow client that reads and an idle connection thus continue. All streams
  of an HTTP/2 connection end, because they share the blocked socket. It is a reset, so that the kernel does not
  keep the unsent bytes. `walgit_http_write_timeout_total` counts it.
  - **Rejected.** A wrapper above TLS: TLS accepts bytes while the socket is full. A close in the layer of D65: it
    does not have the connection. A new key: a blocked write is also time without progress.

- **D68 (2026-12-28): The server stops a push whose checks hang.** After the upload, a check that hung kept its `git`,
  its lock and its files until a restart. `stop::watched` now drops the work of a push after
  `content_fetch.timeout` without progress. Progress is a step of a walk or CPU time of a `git` child
  (`/proc/<pid>/stat`). So a check of many hours continues. The client gets a refusal for each ref, and
  `walgit_push_refused_total{reason="hung"}` counts it.
  - **Publish.** The clock is in a pause from before the publish. A queued push can commit, so only the CAS
    decides about its result. The upload, the wait for another ingest, a sync and a blocking task that nothing
    can end are pauses also.
  - **Files.** `IngestFiles` owns the temporary files and the ingest lock until the last blocking step ends.
  - **Limit.** A process in a system call on a disk that does not answer ends only after this call. A loop that
    uses CPU has progress. Without `/proc`, no `git` child counts as hung.
  - **Rejected.** A total limit: nobody can calculate it for each size of a push. The output of `index-pack -v`:
    it does not cover each phase. `server.request_timeout` as the limit: the report and the 504 would race.

- **D69 (2026-12-28): The server resets an HTTP/2 stream that its client does not read.** D65 ends the work of such a
  request and D67 ends a connection with a full socket. A stream with a full window has neither: hyper does not poll
  its body, so an error of the body cannot reach it. Only the drop of its task resets it, so `http2_stream.rs` has
  its own connection loop with an executor that holds this task. `Parts` gives each response in parts of at most
  16 KiB, and a part that waits for the window for `server.request_timeout` ends the stream. The last byte of a
  chunk is its own part, so the task lives while h2 has blocked data. The connection and its other streams continue.
  `walgit_http2_stream_timeout_total` counts it.
  - **Rejected.** A change in the body alone: hyper does not poll it. A close of the connection: it ends correct
    streams. A fork of hyper: the public executor is sufficient.
- **D70 (2026-12-28): An S3 request ends when it makes no progress.** The SDK limits only the connect, and its check
  for a stalled stream ignores an empty body and the wait after the last byte. A service that accepted a request and
  did not answer thus stopped a publish until a restart. An attempt now ends after 30 s without a piece of the
  request body taken, the head of the response or a piece of its body. The value is 5 min for a body above 1 MiB, a
  part copy and the end of a multipart upload. Three attempts of 30 s let the heartbeat after a failed one end before
  `packs.lease_ttl`. The result of such a write is unknown: the manifest CAS and the leases read back what is stored.
  A delete repeats only after an answer, because a late first DELETE could remove a newer object.
  The delete of a repository continues after a lost answer: it reads the manifest again, and it lists the objects
  again before it repeats a delete. One task owns the removal, so it also continues when its client goes away. D71
  covers a stop of the process.
  - **Rejected.** A repeat of each delete without a version: the manifest and the policy have none. A limit for the
    total time of an attempt: it ends a slow upload that makes progress. Only the check of the SDK: see above.
    Configuration keys: the 30 s depend on the time of a lease.
- **D71 (2026-12-28): Each repository has its own storage folder.** The name was also the place of the objects. A late
  delete could thus remove objects of the next repository with the same name, and a stop during a delete left objects
  that nothing could find. A create now makes a random storage ID, and all objects except `manifest.pb` are in
  `storage/<id>/`. The local directory is `<repo>@<id>.git`, and the caches use the ID in their keys.
  - **Delete.** One CAS replaces the manifest with a deleted entry that lists the IDs to remove. Then the server
    removes these objects and empties the list. The entry stays. A repeated delete finishes a stopped removal, and a
    create or a direct import finishes it before its own CAS. A live manifest thus never exists beside old objects of
    a listed ID. A write without a CAS that ends after the last listing can leave an object in the old folder.
  - **Other servers.** The next freshness check of an open handle gives 404 after a delete, and one 503 if the name
    has a new repository. A clone in progress keeps its local files until it ends.
  - **Check.** `Walgit-Storage-Id` is in the answer of a create and of `GET …/api/settings`. A DELETE with
    `?storage_id=<id>` gives 412 if the name has another repository. `none` names a repository without an ID.
  - **Versions.** A new repository and a deleted entry have `format_version` 1002. An older binary refuses to open
    them. Do not run an older server or import together with this version: its delete does not know the folders.
    Existing repositories stay at their place and keep their format.
  - **Rejected.** A DELETE of the entry after the removal: S3 has no conditional DELETE, so a late one could remove
    the manifest of a new repository. A migration of existing repositories: they work without one.
- **D72 (2026-12-28): A repository can refuse contents.** `[contents]` has a largest size (`max_file_bytes`), a test
  for text (`text_only`: no NUL byte, only valid UTF-8) and path patterns (`paths`). It is off by default, and it is a
  setting of the host or of the repository (D24). Only the content decides about the size and the text, never the name
  of the file. The commits and trees stay complete, and a refused blob is absent as in D50.
  - **Before the store.** A push and a content fetch test the new contents in private files and make a pack without the
    refused ones. The complete push fails if a ref points to a refused content. A repair does the same test, and it
    looks for the paths of each lost content in the full history (`docs/INTEGRITY.md` §3). Upstream follow, both imports
    and `wal add-pack` do not test contents, so they refuse such a repository. An LFS upload gets the status 403, and an
    LFS download does not ask the upstream.
  - **Record.** Version 2 of the absent-blob record has the reason and the size of each refused blob, and the blob API
    shows them. The server writes version 2 only for a record with such a blob. A record keeps a refused blob until a
    fetch or a push brings its content under a rule that permits it.
  - **Publisher.** Each pack with new objects names the rule of its test. In each attempt, the publisher compares it
    with the rule of the manifest that the CAS replaces. If they differ, the client pushes again. Settings that are not
    readable refuse the pack: they do not turn the rule off.
  - **Change of the rule.** It applies to new contents. A stored content stays, and the audit does not report it. After
    a wider rule, a content fetch gets the refused contents of its ranges.
  - **Return to an older version.** A version without this rule cannot read version 2 of the record and refuses
    settings with the section `[contents]`, also if it turns nothing on. Remove the section from the settings of the
    repository and from the file of each host, and restart each server whose file changed. Then run
    `walgit wal drop-refusals <owner>/<name> --apply`: it writes the record as version 1, without the reasons.
    The contents stay absent. Keep the output, because it is the only copy of the reasons. The command refuses a
    record with content ranges, because the older audit would report their refused contents as lost.
    A record with a ref without contents first needs `walgit wal downgrade-record` (D76).
  - **Limits.** A pack whose upload started before the rule can stay in the bucket, but no manifest names it. An LFS
    write that already runs when the rule arrives can leave one object. So set the rule before the first push.
  - **Older images.** An older image does not know the section `[contents]`: it ignores the settings of the repository
    or refuses them, and does not apply the rule. It cannot read a record of version 2. Deploy the image on each host
    first, then set the rule.
  - **Rejected.** A list of file extensions: a name proves nothing about the content. A test after the store: the
    refused bytes would already be there. A refusal of the complete push for each refused content: a client cannot
    remove a file from its old commits.
- **D73 (2026-12-29): A failed contact with a remote has a code for each cause that a caller can correct.** The codes
  are `remote_auth_failed`, `remote_host_key_mismatch`, `remote_not_found`, `remote_unreachable` and
  `remote_tls_failed`. Each other cause is `remote_failed`, also an unknown text and a text that is too long. The
  causes come from the error text of `git` and `ssh` (D51), and no URL or text of a remote may select a code there:
  - **HTTP.** Only the first error line of `git` counts, because text of the remote can follow it without a mark.
    `git` repeats the URL in that line, so the URL is removed before the start of the cause is compared.
  - **SSH.** A line must start with a known text, and the first such line counts. A disconnect message has text of the
    host, so it gives `remote_failed`. `LogLevel=ERROR` must stay: a higher level prints other text of the host before
    the login. After the login, `ssh` does not mark the text of the host, so that text can still select a code.
  - `web/API.md` lists what a code does not prove.
  - **Rejected.** A search in the complete text: a path with `SSL_` at a closed port became a TLS failure. A separate
    code for the status 403: hosts use it for a token without the permission and for a rate limit.
- **D74 (2026-12-29): A read names the commits that refs reach.** `POST …/reached-commits` gets commits and refs, and
  one walk answers for the complete list. "Not reached" needs a proof, so an error, a limit or a damaged object fails
  the complete request:
  - **Walk.** It goes from the refs to the parents and compares the hash of each object that it reads. A missing parent
    is an error. Replacement refs do not apply. The walk reads only commits and tags, so absent contents (D50) do not
    change an answer.
  - **Absent commit.** It is "not reached", but only after a check of the index of each pack in the manifest: the
    object database skips a pack that it cannot open. The refs and the manifest come from one state.
  - **Limit.** The route is no check of the repository. An absent commit that a present child names is damage, but the
    request finds it only if another given commit needs the walk. A walk for each absent ID would remove the short
    answer for the commits of other repositories.
  - **Store.** A walk of remote packs ends its read when its caller goes away or the time is over, so a store that
    hangs does not keep one of the shared places. An error that a retry can correct gives 503.
  - **Commit-graph.** It makes the walk faster and is never necessary. The walk ignores a damaged one.
  - **Rejected.** `git rev-list` with the refs as excluded tips: with a missing parent or a wrong clock it exits with 0
    and names a reached commit as not reached. `git cat-file --batch-check`: a damaged loose commit looks absent.
- **D75 (2026-12-29): A push keeps the sent contents that the repository lacks.** The walk of a push hides the commits
  of the present refs, but the repository can know a commit without its contents (D50). So the push also compares the
  sent blobs with the absent-blob record and searches the history of the pushed refs for them. It stores each one that
  has a permitted path there and that the rule permits (D72), and the record no longer names it.
  - The push does the same search for a sent content that is present and has a mark (D79), and removes the mark.
  - A push whose old and new ID are equal, with a pack, is valid for this purpose. `web/API.md` has both requests.
  - The search reads the newest commits first and stops when it has each content. A content without a permitted path
    costs the complete history, up to the deadline of the push. A push without an absent or marked content starts no
    search.
  - **Rejected.** Hide fewer refs: each push then walks known history.
- **D76 (2026-12-29): A ref can have no contents.** `contents: false` in a content fetch stores the commits and trees of
  a ref. Its entry in the absent-blob record keeps the known commits, so the next fetch is small. The audit does not
  need the contents of such a ref, and a content that another ref needs stays necessary.
  - **Record.** Version 3 exists only for a record with such an entry, because an older version would lose the entry.
    Each other record has the same bytes as before. Deploy the new version on each host before the first such fetch.
  - **More than one start.** The range of a ref can have more first commits in `more_starts`. The ref then needs the
    complete tree of each start and the contents of each later commit. Such a record also has version 3.
  - **Return to an older version.** Stop each caller that sends `contents: false` or a request for marks. Then:
    1. Run `walgit wal downgrade-record <owner>/<name> --apply` with the new version for each repository. It removes
       the entries without contents, the marks and the content state number. A range with more starts gets the present
       commit of its ref as its one start. The refs, the absent IDs and the refused contents stay.
    2. Wait until no retired pack waits for its delete. The same command shows the number.
    3. Stop all hosts, and run the command again. It must print `nothing to do`, without packs that wait.
    4. Remove the keys that the older version does not know from the file of each host, and start the older version.
  - The next fetch of a ref without an entry downloads its history again. Without step 2, the bytes of deleted contents
    can stay in the bucket.
  - A fetch skips a tag that does not lead to a commit, so such a tag does not stop the other refs.
  - **Another target.** A push can move such a ref to a blob, a tree or a tag of one. The entry then has no effect, and
    the ref keeps all contents of its target (D50). The next request for marks removes the entry. The audit reports a
    lost content of such a target, also for a ref without an entry (`docs/INTEGRITY.md`).
  - **Rejected.** No entry for such a ref: each fetch then downloads the history again.
- **D77 (2026-12-29): `POST /api/v1/remote-commits` tests commits at a remote and stores nothing.** A "no" needs a
  proof. Each other case is "unknown" with a reason.
  - **An absent commit** needs the refusal `not our ref` over protocol 2, because protocol 0 gives the same text for a
    present commit that no ref names. The version comes from the trace of the same fetch.
  - **"Not contained"** needs the complete history of the ref: a walk that needs each parent ends without an error. A
    shallow remote thus gives "unknown".
  - **Cleanup.** The files of one call are in one private directory. The server waits for the end of its processes,
    deletes the directory and then answers. The work has its own task, so a client that goes away does not skip this.
  - **Rejected.** The exit code of `git fetch` as a proof: it is not the same for each transport. The answer of an
    `ls-remote` as a proof for a commit: it has only the tips.
- **D78 (2026-12-29): The bytes of a deleted content have an end time.** A retired pack with such a content gets
  `delete_after` in the manifest. After this time it has no route, and the unit `expire-packs` deletes its objects.
  - **Order.** The unit first writes a tombstone with a CAS, then deletes the objects, then tests that they are absent.
    Each publish is a CAS on the same manifest. So the publish comes first and the pack stays, or the tombstone comes
    first and the publish finds it. The state is in the manifest, so another host can continue after a stop.
  - **Checksum.** The checksum of a tombstone never becomes live again, because the store has no conditional delete and
    a late delete can come at any time. A push with such a pack stores the same objects in a pack with other bytes. A
    compaction and a direct import end with an error.
  - **Hosts.** Each host removes the local files and the cached blocks of ended packs in each hour, also without a
    request. A host with an active reader tries again in the next hour, and `walgit_cache_ended_packs_waiting` counts it.
  - A download that runs longer than `maintenance.deleted_contents_retention` breaks. A new fetch gets live packs.
  - **Rejected.** A test before the delete without a tombstone: a publish can come between them. An end time for each
    retired pack: a download of a pack without a deleted content has no reason to break.
- **D79 (2026-12-30): Unused contents get a mark first.** `POST {repo}/api/unused-contents` marks each present content
  that no ref needs. A mark changes no read and deletes nothing. `web/API.md` has the request.
  - **Needs.** A ref with a range needs the contents of its range. A ref without a range needs its complete history,
    because the repository can have the only copy. A push that creates a deleted ref again removes its old range.
    A ref that does not lead to a commit needs all contents of its target, also with a range or without contents.
  - **Places.** 4 requests run at the same time on a host. They have their own places, because a request can take an
    hour and a fetch counts its wait for a place against its time limit.
  - **State number.** `content_state` changes with each ref, range and mark. The request names the number for which its
    list of refs is correct, and its CAS tests this number. A fetch with contents that changes no ref also changes it.
  - **Return of a content.** A push or a fetch removes the marks of the contents that its refs need, in its own CAS. If
    it cannot calculate them in 30 seconds, it removes all marks. The next request makes them again. A push also
    removes the marks of the contents that it sends (D75), and this alone is a reason for a CAS.
  - **Errors.** A part of the needed contents is never a result: each error of `git` and each limit ends the request
    with `incomplete`, and nothing changes. Answers and tasks have only numbers.
  - **Cost.** With marks, each push takes the guarded path, because the short path tests the serving copy, which can
    still have a deleted content. With 100,000 commits and 10,000 marks, this adds 100 to 180 ms to the median of a push
    (from 89 to 207 ms for a new commit with one ref). In a repository with a record, each push already takes this path, and
    marks add less than 20 ms. The scratch repositories of a push link the commit-graph of the serving copy. Without
    the link, marks add about 500 ms.
  - **Rejected.** A delete in the request: a content can return after a short time, for example with a force push back.
- **D80 (2026-12-30): One CAS deletes a batch of unused contents.** The unit `delete-unused` takes marks that are
  older than `maintenance.unused_contents_delay` and writes the packs that have these contents again without them. One
  CAS retires the old packs with an end time (D78), writes the IDs into the absent-blob record and removes the marks.
  - **Tests.** The unit calculates the needs of all refs again, also for a ref that the mark request did not name. Each
    attempt of the CAS compares the marks, the refs, the ranges, the paths and the rule with those of the calculation.
    Each attempt also refuses to delete the target of an annotated tag below `refs/tags/`. This test does not use the
    calculated needs. It does not see the blobs of a tree, or a tag object that a ref outside `refs/tags/` names.
  - **Older writers.** `deleted_revision` of the record is the revision of the last delete and stays in each later
    record. A publish with a pack and an older base, or without a base, gets a conflict and calculates again.
  - **Stop.** Before the CAS, all contents are present and the marks stay. After it, the delete is complete. The unit has
    no other state, so any host can start again. One batch writes about `maintenance.unused_batch_bytes`.
  - **Rejected.** A second mark for the start of a delete: the delete has one commit point and needs no state before it.
- **D81 (2026-12-31): One request lists all files below a directory.** `GET …/files/{commit}/{path}` gives the path,
  mode, ID and size of each file, link and submodule, in pages. `web/API.md` has the request.
  - **Sequence.** The walk goes through each tree in its own order, which compares a directory as `name/`. This gives
    the byte order of the complete paths without a sort. The pages need this order, so a tree with another order is
    damage. `git ls-tree` lists such a tree, but this route gives 500.
  - **Pages.** `after` has the last path of the page before. The walk goes directly to it and skips each tree that ends
    before it. It stops after entry `n + 1`, so a smaller `n` reads fewer trees.
  - **Errors.** A caller takes the pages together as the complete list. So an absent or damaged tree is an error (500),
    and only a proven absence of the commit or the directory is a 404.
  - **Unknown size.** A content can be absent (D50). A refused content has the size from the absent-blob record. Each
    other one has no size, and its page is `no-store`, because a later fetch or push can bring the content.
  - **Limits.** 4 lists run at the same time on a host, with their own places. A page has at most 8 MiB of paths, and a
    path has at most 8 KiB, because `after` must fit into a URL. The walk remembers the trees without a file, because
    nested ones can make a very large number of paths. The entries of the open trees have at most 64 MiB for each
    list: a pack of 154 KB with 1600 nested trees used 800 MB. Above it, the request fails (500).
  - **Cache.** Only a page of at most 1 MiB goes into the memory cache of the immutable answers, and none goes into the
    store. The check of the permission and of the repository comes first.
  - **Rejected.** A sort of the complete list: each page then reads all trees. An offset in place of `after`: the walk
    must then start at the first file. A cache of each page: a few large lists would remove all other answers.
- **D82 (2026-12-31): One request reads many blobs.** `POST …/blobs` gets blob IDs and streams one result for each: a
  JSON line, and the raw bytes after an `ok` line. `web/API.md` has the request.
  - **Absent.** It needs a proof: a miss in the index of each pack of one manifest. A pin keeps the local packs until
    the last result. An error fails the request, or it breaks the answer before its end line.
  - **Progress.** The first result is ready before the status line, and the first content always fits. A caller that
    repeats the `not_sent` IDs thus gets each content.
  - **Memory.** An answer holds one content and a few parts of 64 KiB, and it waits for the client. The header gives
    the size, so a content above the limit is not loaded.
  - **Decode limit.** A delta base can be much larger than its content: a pack of 511 KB stopped a server with 2 GB.
    `POST …/blobs`, `GET …/blob` and the README of `GET …/tree` thus share `server.max_decode_bytes` in a process.
    Other reads of objects have no part in it: commits, trees, fetches and pushes. The headers of the delta chain
    give the cost before the read: two times the largest object, plus the deltas. A read of a content from the store
    thus keeps only its result in the cache, and not the steps of its chain. A read takes one part, waits for no
    other limit while it has it, and gives it back before the send. The parts go out in the order of the requests,
    so a large read that waits holds back later small ones. `too_costly` is final: a repeat cannot help. A listing
    then has no README, as for one above 2 MiB.
  - **Copies.** An object can have more than one copy. The server tries them in the order of their cost, and compares
    the hash of each one. An error is the answer only if no copy is good. `GET …/blob` then gives 500, not 404.
  - **Places.** 4 reads run at the same time on a host, with their own places. A full host gives 503 immediately. A
    client that reads slowly loses its answer 5 minutes after the time limit. Until then it keeps its place, and it
    can start again. 4 slow clients can thus keep all places.
  - **No compression.** The route is outside the layer for web answers, whose predicate accepts this content type.
  - **Rejected.** JSON with base64: one third more bytes, and the server must hold a complete content as text.

## 5. Working rules

- **No backwards compatibility (pre-1.0, banner at top):** change the shape and delete the old one in the same
  commit — no aliases, shims, deprecated routes/keys/fields. Only bucket formats (WAL, manifest, log, checkpoint
  protos) stay append-only/replayable.
- Keep this file current: append decisions with a number and a date; never delete history, replace it with the
  decision that superseded it.
- **Never block the async runtime**: no blocking git/fs work (repack, midx, commit-graph, gix reopen, large
  reads/copies) on a tokio worker — `spawn_blocking`; every `refresh()` on an async path is `refresh_async()`. A
  change of the local refs goes through `RepoHandle::write_refs`: its blocking task owns the lock, so the lock
  outlives a caller that goes away. Pack
  materialization runs on the **bulk runtime** (`sync::on_bulk_runtime`). The runtime watchdog logs "async runtime
  stalled" with `inflight` and `tasks_running`: `inflight = 0` at a late tick ⇒ the platform paused the process,
  `inflight > 0` ⇒ a real stall — look at `lock_wait_max_ms` and `walgit_lock_wait_seconds{lock}`. Bulk bytes never
  share a transport with the control plane (`store.gcs.bulk_clients`, `bulk_concurrency`).
- **Correct is not sufficient.** Every protocol change (publish, sync, leases, checkpoints, pack delivery) is also
  judged on critical-path round trips against the bucket — read `docs/ROUNDTRIPS.md`, update its budget table, put
  before/after depth in the commit, keep verification on the failure path, assert request budgets in the sim.
- **Standalone first (D39):** a feature must work with walgit hit directly (no edge, in-process TLS, bytes
  streamed by walgit). Anything an edge takes over is announced per request in `X-Walgit-Capabilities`; never
  infer an edge from config, never hardcode a hostname in `crates/` or `web/`.
- **S3 and GCS are both first class.** Every store feature has both implementations and runs in the contract
  suite (`just test-s3` against rustfs, `just test-gcs <bucket>`); "GCS only" is a bug.
- **Use the rig before prod** (`just dev-store` → `walgit-server --config walgit.standalone.toml`). Exercise
  ordinary clone/fetch and bounded maintenance against the rig before testing on large repositories.
- No new auth paths (§1.3). No LIST on hot paths. No unbounded buffering of packs in memory. No full
  materialization above `cache.max_bytes` in budget mode. No silent long operations (make it a task, narrate it).
- Every immutable response: `immutable` + strong ETag + Range; every ref-dependent response: SWR + ETag.
- Before changing the wire/store formats: proto is append-only; manifests/log entries must stay replayable by
  old readers within the retention window.
- Web: pnpm + Vite, `pnpm run build` must pass oxlint/tsc. Config: `walgit.example.toml` documents every key;
  change it with the code.
- Test tiers: `just test` (fast, < 1 min), `just e2e`, `just warnings`, `just clippy` (the
  `[workspace.lints]` set, `-D warnings`), `just ci` = all four plus `just sim` and `just smoke`; the **simulation
  suite** `cargo test -p walgit-server --test sim` (fault links per instance over one truth store: crash,
  partition, stale, lost response, orphan scenarios + randomized seeds `WALGIT_SIM_SEEDS`/`WALGIT_SIM_SEED`);
  `just test-slow` (ignored benches); `tests/e2e.sh` against a running server (`WALGIT_E2E_BASE_URL`,
  `WALGIT_TOKEN`); `tests/content-rule/run.sh all` (needs Docker with Compose and buildx, and `RULE_STORE_IMAGE`;
  not a part of `just ci`). Never `cargo test --workspace --no-fail-fast` in a session; wrap ad-hoc cargo in `timeout`.
- Known flaky (find the cause, not the assertion): `fetch_from_front_that_serves_the_base_remotely` (~1 in 3
  under the full e2e suite: base published without `has_commit_graph`). It passes alone.
