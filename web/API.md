# The API: repository-prefix lanes, one SDK

Context: **the wire contract of the JSON API + SDK** (D15/D20/D26/D27), normative, for UI/SDK/site authors and for
anyone changing `crates/walgit-server/src/web/*`. Caching rules (§2a), SSE envelope (§2b), tasks (§2c) apply to
every endpoint.

The programmatic surface of walgit (D20, the *Bring Your Own Tool*
shape): everything the bundled UI, another site, an agent or a script needs.
A Git host that implements this surface (JSON over HTTP plus the hosting rule
of §1) can serve the built UI unchanged; nothing in `web/src` depends on
walgit internals except the optional `overview`/`ops`/`tasks` endpoints.

```
https://git.example.com/{owner}/{repo}/api/…           bearer lane   a bearer token or the same-origin session cookie
https://git.example.com/{owner}/{repo}/api-browser/…   browser lane  credentials: "include" (other origins; the cross-origin cookie lane)
https://git.example.com/api/v1                         non-repo      discovery, me, authenticate, owners, remote-refs, remote-commits (+ /api-browser/v1/me|authenticate for the browser lane)
https://git.example.com/repos.js                       the SDK       window.repos — permanent URL on every host
```
Lanes differ by **credential handling** and CORS (D27): the bearer is a walgit access token (`/_auth/tokens`), a
static token, or an ID token from the OIDC issuer (`GET /services/setup.json` returns the setup commands). Browser
calls carry the session cookie (`walgit_session`, minted by `/_auth/login` → the issuer → `/_auth/callback`) with
`credentials: "include"`. No lane-first forms, no aliases.

Reference implementation: `crates/walgit-server/src/web/{v1,api,ui}.rs`.
Client: **`web/sdk/repos.ts`** (the SDK; the SPA's `web/src/api.ts` is a thin
adapter over it — the dogfood rule) and `web/src/use-resolved.ts` (the
resolve-then-fetch-by-sha flow of §2a).

## 0. Lanes and auth (D27)

| Lane | Path | Who | Credentials |
|---|---|---|---|
| **bearer / same-origin** | `/{owner}/{repo}/api/…` (+ `/api/v1/…` for non-repo) | git tooling, CI, agents, scripts, and the bundled same-origin UI | `Authorization: Bearer <token>`, or the same-origin session cookie |
| **browser** | `/{owner}/{repo}/api-browser/…` (+ `/api-browser/v1/me\|authenticate`) | other allowed origins loading `repos.js` | `fetch(…, {credentials: "include"})`; the session cookie from walgit's own sign-in (`/_auth/login`) |

**The repository prefix comes first on every lane** — it is the only routing key (D26: one edge rule sends
`/acme/monorepo*` to its host). Both lanes hit the same handlers; they differ by credential handling and CORS,
never by a rewrite. There are no other forms: the lane-first `/api/v1/repos/…`, `/api-browser/v1/repos/…` and the
pre-D15 `/services/api/{owner}/{repo}/…` are gone (prototyping phase — no aliases, AGENTS banner).
Every request authenticates (§1.3 of AGENTS.md); a missing/expired browser
session answers `401` and the SDK opens **`/api-browser/v1/authenticate`** in a popup —
walgit's own sign-in (`/_auth/login`) runs before the application page `postMessage`s
`{type: "repos:authenticated"}` to its opener and closes — then retries once.
`GET /api/v1/me` → `{principal, write, anonymous}` (`no-store`).

CORS: origins listed in `server.cors_origins` (exact, or one leading `*.`,
e.g. `https://*.docs.example.com`) get `Access-Control-Allow-Origin: <origin>`
+ `Allow-Credentials: true` + `Expose-Headers: ETag, …` + `Vary: Origin` on
`/{owner}/{repo}/api[-browser]/*` and `/api*`; preflights are answered without auth; a state-changing request from
any other origin is refused (403) before reaching a handler. No CORS headers
anywhere else. Empty list (default) = no cross-origin lane at all.

Versioning is app-owned: additive changes ship as they are; a breaking change of the repo surface gets a new
lane segment (e.g. `/{owner}/{repo}/api2/…`) without infrastructure work.

## 1. Hosting contract

| What | Rule |
|---|---|
| Asset base | Built assets are served under **`/_ui/`** (`vite.config.ts` `base: "/_ui/"`, content-hashed filenames, `public, max-age=31536000, immutable`, strong ETag, brotli/gzip precompressed; `index.html` is `no-cache` + ETag and carries the import map; see `web/README.md`). |
| Page routes | Every UI route below MUST return `web/dist/index.html` (`text/html; charset=utf-8`, `Cache-Control: no-cache`) so deep links and reloads work: `/`, `/{owner}`, `/{owner}/{repo}`, `/{owner}/{repo}/tree/*`, `/{owner}/{repo}/blob/*`, `/{owner}/{repo}/commits`, `/{owner}/{repo}/commits/*`, `/{owner}/{repo}/commit/*`, `/{owner}/{repo}/wal`, `/{owner}/{repo}/settings`, and `/api` (the "API" docs page in the UI; `?repo=owner/name` pre-fills its examples; `/api/v1` itself is the JSON discovery document). |
| API base | **`/{owner}/{repo}/api`** (bearer / same-origin cookie) and **`/{owner}/{repo}/api-browser`** (cross-origin browser), D15/D26/D27: one path prefix per repository, so the edge routes e.g. `acme/monorepo` to its host. Non-repo: `/api/v1` (discovery, `me`, `authenticate`, `owners`, `remote-refs`, `remote-commits`), `/services/api/owners*`, `/services/api/instance`. The bundled UI fetches same-origin with the session cookie and `Accept: application/json, text/event-stream`. No aliases or application sessions. |
| Public lane | **`/services/public/*`** — the one open prefix besides health and the SDK (nginx skips `auth_request` there; the app never authenticates here and never reads repo data). Today exactly `/services/public/install.sh[?repo=owner/name]` (`text/x-shellscript`, `Cache-Control: public, max-age=300`); plus `/services/public/ca.pem` (the certificate this process presents when it terminates TLS itself, `application/x-pem-file`, D39; 404 behind an edge); anything else under it is 404. |
| Setup | `/services/setup.json[?repo=owner/name]` — the clone/setup recipes (`setup::Recipes`: `token_url`, `install`, `install_url`, `plain_clone`, `blobless_clone`, `manual_clone`, `setup_text`, and `ca_url` + `trust` when the host terminates self-signed TLS itself — D39), `no-cache`; `/services/public/install.sh[?repo=]` — the one-time installer (open lane, AGENTS §1.3) (POSIX sh). The Clone menu and the API page render these, never their own copies. |
| Auth | `/_auth/login?next=`, `/_auth/callback`, `/_auth/logout`, `/_auth/me`, `/_auth/check` (an `auth_request` target for an edge), `/_auth/tokens` (GET: the token page; POST: mint a walgit access token for the signed-in principal, `{token, principal, write, expires_at}`, same-origin only) — in-app OIDC sign-in + session cookie. Off until `session_secret` + the OAuth client are set. |
| SDK | `/repos.js` (IIFE, registers `window.repos`) and `/repos.mjs` (ESM), built from `web/sdk/repos.ts` into `web/dist/` by `pnpm run build`; `no-cache` + strong ETag, precompressed. These data-free routes are open at the application. |
| Dev | `vite dev` proxies `/api/`, `/api-browser/`, `/services/api/` and `/{owner}/{repo}/api[-browser]/…` (plus git paths) to `$WALGIT_URL` (default `http://127.0.0.1:8080`). |

Path segments in URLs are `encodeURIComponent`-encoded per segment by the
client (`enc()` in `api.ts`); `/` between segments is literal. Servers must
decode each segment.

## 2. Conventions

- **Success**: `200`, `Content-Type: application/json`, plus the cache
  headers in §2a. The UI relies on the browser HTTP cache — it does not
  cache in JS — so the headers are the contract. The server must still
  return a **consistent, up-to-date** view on every revalidation (walgit
  reconciles the warm repo against the WAL before every read; another host
  must offer the same "read your own push" guarantee or the UI will show
  stale refs after a push).
- **Errors**: non-2xx with a **plain-text body** (the message is shown
  verbatim in the UI's error box). `404` for unknown owner/repo/ref/path/
  sha (walgit maps git's "Not a valid object name", "not a tree object",
  "unknown revision", "bad revision", "does not exist" to 404); `5xx` for
  server faults. A full server (`server.max_concurrent_requests`) answers
  `503` with `Retry-After: 15` after a wait of up to 5 s. A request without
  progress for `server.request_timeout` gets `504`, or a broken response
  if the response started. The result of a change is then unknown: read
  the state before you repeat the request. No JSON error envelope.
- **Null safety**: every array field MUST be `[]` when empty, never `null`
  (the UI calls `.length`/`.map` directly).
- **Timestamps**: RFC 3339 strings (`%aI`/`%cI`), e.g.
  `2026-08-19T11:55:42-04:00`.
- **SHAs**: full 40-hex (SHA-1) strings. The UI abbreviates for display and
  uses full SHAs in links.
- **Sizes**: bytes, integers.

### 2a. Caching — the central design rule

Two classes of URL, and the client is built so that almost every request
falls in the first:

| Class | URLs | Headers |
|---|---|---|
| **Sha-addressed, immutable** | `tree/{sha}/…`, `blob/{sha}/…`, `commits?ref={sha}`, `commit/{sha}` where `{sha}` is a full 40-hex sha | `Cache-Control: private, max-age=31536000, immutable`. Content can never change; browsers never re-ask. |
| **Ref-dependent** | `owners`, `owners/{o}`, `refs`, `refs/branches`, `refs/tags`, `resolve/…`, and any tree/blob/commits/commit addressed by a *name* | `Cache-Control: private, max-age=0, stale-while-revalidate=60` and, where there is a natural one, `ETag: "<resolved sha>"` with `If-None-Match` → `304`. |

Flow per navigation: one ref-dependent call (`resolve`, SWR — paints
instantly from cache, revalidates in the background; a `304` costs the
server only the freshness check it would do anyway), then one
sha-addressed call (immutable — usually a cache hit on revisits, back
button, ref switch that lands on the same commit). `refs` is fetched once
per repository visit.

**Guidance for implementers** (this is where a monorepo-scale host wins or
loses):

- Make `resolve`, `refs` and the ref lists fast under *any* ref count: O(k)
  exact lookups for resolve (k = path segments), O(1) for `refs`, bounded
  output for the lists. Never "load all refs, then filter" per request.
- Keep an in-process **LRU of resolved ref → sha** (and of ref-list pages
  keyed by `(repo, kind, prefix, q, after, n)`) invalidated by the repo's
  ref-state version (walgit: the WAL manifest version; elsewhere: the refs
  ETag / packed-refs mtime / reftable generation). Serve `304` straight from
  that cache when `If-None-Match` matches.
- Honour **stale-while-revalidate** server-side too: if you front the API
  with a cache (CDN, nginx, Varnish) let it serve stale ref-dependent
  responses while one request refreshes; the UI is designed to tolerate
  ≤60 s-old ref data because the second, sha-addressed step is always exact.
- Sha-addressed responses are safe to cache **anywhere, forever** (shared
  caches included, if your auth model allows; walgit says `private` because
  a cloud IAM proxy sits in front). An LRU of rendered tree/commit JSON keyed
  by `(sha, path)` turns repeat views into memory reads.
- Use `private` unless every caller is allowed to see every repo; then
  `public` lets a shared cache absorb the load.

### 2b. Long answers — the SSE envelope

Some answers need work that takes seconds or minutes on a cold instance:
downloading a repo's packs (materialize), downloading pack **indexes** for a
repo too large to materialize (objects are then read from the store by
range), reading objects remotely, running a maintenance task. The UI must
never stare at a silent spinner, so every JSON endpoint accepts

```
Accept: application/json, text/event-stream
```

and answers in one of two ways, chosen by the server:

* **Plain JSON** (with the §2a cache headers) whenever it can answer
  immediately — cached render, packs on disk. The browser HTTP cache keeps
  working; this is the normal case.
* **`text/event-stream`** otherwise: a sequence of packets, then exactly one
  terminal packet. Standard packet names (shared by every streaming endpoint,
  including `…/tasks/{id}`, `POST …/ops/{op}`, `POST …/content-fetch` and
  `POST …/unused-contents`):

| `event:` | `data:` (JSON) | Meaning |
|---|---|---|
| `notice` | `{"text": "Downloading 1 pack index (2.1 GB)"}` | What the server is doing now. Show it. |
| `progress` | `{"label","done","total"?,"unit","percent"?}` | A bar; `total` absent = indeterminate. The latest packet per `label` wins. |
| `task` | `{TaskRecord}` (see §4 Tasks) | A background task this request depends on started/changed/finished. |
| `result` | *exactly the JSON body the plain endpoint returns* | Terminal. |
| `error` | `{"status": 503, "message": "…"}` | Terminal. Same text the plain endpoint would send. |

Comment lines (`: keepalive`) may appear at any time. A client treats the
stream as: render notices/progress live, resolve with `result`, reject with
`error`; if the stream ends without either, that is an error too. Streamed
results are not HTTP-cacheable, but the server keeps them in its immutable
render cache (and, for remotely served repos, in the object store), so the
*next* request for the same sha is plain JSON.

`…/blob/…?raw` is a page navigation and never streams.

### 2c. Tasks

Anything long-running is a **task** with a unique id, discoverable per repo:

* `GET …/tasks` → `{"hostname","running":[TaskRecord],"recent":[TaskRecord]}`
  (`Cache-Control: no-store`). `running` is what is happening to this repo on
  the instance that answered; the UI shows them as a pill in the repo header
  (spinner + job name + percent, click for the full list) and polls while any
  is running. Because routing is random, a task that vanishes from `running`
  counts as finished only when the same instance answered or `recent` lists it
  with a result — not when a different instance answered.
* `GET …/tasks/{id}` with `Accept: text/event-stream` → attach: `task` packet,
  replay of the packets so far, then live, then `result`
  (`{"task": TaskRecord, "value": …}`) or `error`. Without SSE accept → the
  `TaskRecord` as JSON. `404` if unknown here (tasks are per instance; the
  record says `hostname`).
* `POST …/ops/{op}?params` (write permission) → starts a maintenance task and
  returns the same attach stream; if the same `(repo, kind)` is already
  running, the response attaches to it instead of starting a second one.
* `POST …/ops/compact?base=1` → stores a request for a full rebuild of the packs
  in the repository, then starts a `base-rebuild` task that waits until a
  maintainer serves it. The first `notice` has the number of the request. The
  request stays stored if the stream, the task or the server ends. An equal
  request, with no push between the two, joins the open one. The `value` of the
  result is `{"outcome": "served", "request": n}`. An `error` tells if the
  request is still stored. Before the start of the task, the answer is plain
  text: `409` = nothing is stored, because pack maintenance is disabled or the
  repository has no pack; `500` = a store error, the request can be stored all
  the same, and it is safe to send it again.
* `POST …/ops/cancel-base` → ends the open request without a rebuild. A unit that
  already runs continues. The `value` is `{"cancelled": n}`, or
  `{"cancelled": null}` if no request is open.
* `POST …/ops/delete-unused` → deletes one batch of the marked contents that are
  older than `maintenance.unused_contents_delay`. The maintenance also does this.
  The `value` is `{"result": "deleted", "objects": n, "packs": n,
  "superseded": n}`, or a `result` of `not_due` or `lease_held`. A deleted
  content gives the same answers as each other absent content.
* `POST …/ops/expire-packs` → deletes the bytes of the retired packs whose end
  time is over.
* `POST …/content-fetch` (write permission) → starts a fetch and returns the
  same attach stream. An equal request attaches to the running fetch, also with
  another credential. A different request gets `409 fetch_running`.
* `POST …/unused-contents` (admin permission) → starts a calculation of the
  contents that no ref needs and returns the same attach stream. An equal request
  attaches to the running one. A different request gets `409 mark_running`.

`TaskRecord`: `{id, kind, repo, hostname, started, finished?, elapsed_ms,
ok?: bool, summary, progress?: {label,done,total?,unit,percent?},
log_tail: [string], params?: {…}}`; `ok` absent = running. Kinds today:
`materialize`, `remote-index`, `fsck`, `compact`, `base-rebuild`,
`cancel-base`, `checkpoint`, `sync`, `rematerialize`, `content-fetch`,
`unused-contents`, `delete-unused`, `expire-packs`. The `params` of an `unused-contents` are only `request` (a
digest), `refs` (a number) and `dry_run`. The
`params` of a `content-fetch` are only `request` (a digest without the
credential), `remote` and `refs` (a number).

A `summary` has at most 2048 bytes, and a `notice` and a line of `log_tail`
have at most 1024 bytes. A longer text keeps its start and its end, with
` [...] ` between them. The `message` of an `error` packet has no limit.
For a `base-rebuild`, it can be the stored error of the request, which has
at most 2048 bytes.

## 3. Ref + path resolution (`{rest...}` routes)

Page URLs are GitHub-shaped: `/{ref}/{path}` with no delimiter, so
`feature/x/src/main.go` is ambiguous. The **server** resolves it (the client
never has the ref list) via `GET …/resolve/{rest}`:

1. For `rest = s1/s2/…/sk`, the candidates are the k prefixes `s1`,
   `s1/s2`, … as branch names and as tag names — **2k exact ref lookups**
   (walgit: one `for-each-ref` with those 2k exact patterns; a packed-refs or
   reftable host does k binary searches). Do **not** scan all refs.
2. The **longest** candidate that exists wins; on equal length a branch
   beats a tag. The remainder (leading `/` trimmed) is the path.
3. No match → the **first segment** must be a revision git can resolve to a
   commit (full/abbreviated sha; `HEAD`); `kind: "commit"`. Otherwise `404`.
4. Empty `rest` → the default branch (`refs.head`); `404` if unborn.

Tags resolve to the **peeled** commit. Tree/blob/commits endpoints also
accept a name in `{ref}` and apply the same rule server-side, but the UI
always sends the sha it got from `resolve` so those requests are immutable.
Responses echo `ref`, `sha` and `path` so the client never re-splits.

## 4. Endpoints

### `GET /api/v1/owners`

Top-level namespaces.

```json
["demo", "jane"]
```

Sorted, `[]` if none. Must come from the authoritative repo list (walgit
lists the object store, not local disk, so a cold node sees everything).
Cache: SWR (§2a).

### `GET /api/v1/owners/{owner}/repos`

Repositories under one owner, short names only.

```json
["hello", "walgit"]
```

Sorted, `[]` for an unknown/empty owner (200, not 404). Cache: SWR.

### `GET /api/v1/me`

```json
{ "principal": "jane@example.com", "write": true, "anonymous": false }
```

`401` without credentials. `Cache-Control: no-store`.

### `POST /api/v1/remote-refs`

The branches and tags of a remote that the caller names. Needs the write
permission. It needs no repository here and stores nothing. The SDK has no
method for it, because the body can have a credential.

```json
{
  "remote": "https://git.example.org/o/r.git",
  "credential": { "kind": "https_token", "username": "robot", "token": "…" },
  "timeout_seconds": 60
}
```

- `remote`: `https://…`, `ssh://user@host[:port]/path` or `user@host:path`.
  A user or a password in an `https` URL, a query and a fragment are errors.
- `credential` (default `{"kind": "none"}`): `none` and `https_token` are for
  `https`; `{"kind": "ssh_key", "private_key", "known_hosts"}` is for SSH. The
  key must have no passphrase. `known_hosts` must have the host, as
  `[host]:port` if the port is not 22. `git` sends the token only to a remote
  that offers HTTP Basic.
- `timeout_seconds`: 1 to 300, default 60. It includes the wait for one of the
  8 places that all callers of a process share.

```json
{
  "head": "refs/heads/main",
  "refs": [
    { "name": "refs/heads/main", "sha": "<commit>", "peeled": null },
    { "name": "refs/tags/v1", "sha": "<tag object>", "peeled": "<commit>" }
  ]
}
```

`head` is null if the remote has no refs or its `HEAD` is detached. An empty
remote gives `"refs": []`. `Cache-Control: no-store`.

An error is plain text, `<code>: <reason>`. It never has a value of the body
or text from the remote.

| Status | Code | When |
|---|---|---|
| 400 | `invalid_request` | The JSON, the URL, the credential or the time is not valid |
| 403 | | No write permission |
| 413 | `limit_exceeded` | A body above 256 KiB, a list above 16 MiB or 100,000 refs |
| 422 | `remote_refused` | The scheme is not permitted, or the host has an address that is not public. `content_fetch.private_hosts` permits a host. |
| 502 | `remote_auth_failed` | The remote refused the login or the permission: HTTP status 401 or 403, or a refused SSH key |
| 502 | `remote_host_key_mismatch` | The SSH host key is not in `known_hosts`, or it is a different key |
| 502 | `remote_not_found` | The remote reports that the repository does not exist |
| 502 | `remote_unreachable` | The name does not resolve, or there is no connection |
| 502 | `remote_tls_failed` | The TLS connection or the certificate is not valid |
| 502 | `remote_failed` | Each other cause: a redirect, another HTTP status, an answer that is not valid, an unknown text |
| 504 | `limit_exceeded` | The time is over |

A code does not prove more than the remote shows:

- A host can report `not found` for a repository that the credential cannot
  read. A host can also ask for a login if the repository does not exist.
- A host can use the status 403 for a rate limit or a blocked address. The code
  is `remote_auth_failed`. The status 429 and each status 5xx give
  `remote_failed`.
- After the login, an SSH host can send any text, and `ssh` does not mark it. So
  the host can cause each of these codes except `remote_tls_failed`.
- A host can report an absent repository in its own words, over SSH or in the
  Git protocol. The code is then `remote_failed`.
- An SSH host that accepts the connection and sends nothing gives
  `remote_unreachable` after 15 s, or 504 if `timeout_seconds` is shorter.
- A host that closes or resets the connection during its start gives
  `remote_unreachable`, `remote_tls_failed` (only HTTPS) or `remote_failed`. The
  code depends on the timing, so do not tell these cases apart.
- An SSH host that sends a disconnect message gives `remote_failed`.

### `POST /api/v1/remote-commits`

Does a remote have commits, and does a ref of the remote contain them? Needs
the write permission. It needs no repository here and stores nothing. The SDK
has no method for it, because the body can have a credential.

```json
{
  "remote": "https://git.example.org/o/r.git",
  "credential": { "kind": "https_token", "username": "robot", "token": "…" },
  "timeout_seconds": 60,
  "max_bytes": 67108864,
  "entries": [
    { "sha": "<commit>", "ref": "refs/heads/main" },
    { "sha": "<commit>" }
  ]
}
```

- `remote`, `credential`: as for `POST /api/v1/remote-refs`.
- `timeout_seconds`: 1 to 300, default 60. It includes the wait for one of the
  4 places that all callers of a process share. The cleanup comes after it, so
  the answer can take some seconds more.
- `max_bytes`: above 0. The default and the maximum are
  `content_fetch.remote_commits_max_bytes`. It limits the private files of the
  call. The server looks each 200 ms, so the files can exceed it.
- `entries`: 1 to 50. `sha` is a full ID. `ref` is the full name of a ref.

```json
{
  "entries": [
    { "sha": "<commit>", "exists": "yes", "ref": "refs/heads/main",
      "ref_commit": "<commit>", "contained": "unknown", "contained_reason": "bytes" },
    { "sha": "<commit>", "exists": "no" }
  ],
  "bytes": 12345
}
```

One result for each entry, in the sequence of the request.
`Cache-Control: no-store`.

- `exists`: `yes`, `no` or `unknown`. `no` also applies to the ID of an object
  that is not a commit. `yes` can apply to a commit that no ref reaches.
- `contained`, only with a `ref`: `yes`, `no`, `unknown` or `ref_absent`.
- `ref_commit`: the commit of the ref, only if the remote has the ref. The
  result belongs to this commit.
- `bytes`: the size of the private files at the last look.

The two results are separate: `contained: no` can come with `exists: unknown`.
The complete history of the ref then proves that the ref does not contain the
commit, but the remote can still have it.

`no` is a proof at the time of the call. A later push can change it. `unknown`
is not `no`, and it has a reason in `exists_reason` or `contained_reason`:

| Reason | Meaning |
|---|---|
| `time`, `bytes` | A limit ended the work. The proven results stay |
| `refused_by_remote` | The remote does not send an object by its ID, or its refusal is no proof. An SSH host that does not accept `GIT_PROTOCOL` gives this for each absent commit |
| `object_format` | The ID has another hash length than the IDs of the remote |
| `commit_absent` | `exists` is `no`. The history of a shallow remote can still have the commit, so this is not `contained: no` |
| `ref_not_commit` | The ref leads to a file tree or to a file content |
| `shallow_remote` | The history of the remote is not complete, and its present part does not have the commit |
| A code of the status 502 | This one fetch failed |

Treat a reason that is not in this table as `unknown` too. An error of the
complete call is as for `POST /api/v1/remote-refs`. The status is 504 only if
the time ends before the list of the refs is complete.

### `GET /{owner}/{repo}/api`

```json
{ "owner": "acme", "name": "monorepo", "full_name": "acme/monorepo",
  "head": { "name": "main", "sha": "807d45a6…" }, "branches": 12, "tags": 3,
  "clone_url": "https://git.example.com/acme/monorepo.git",
  "html_url": "https://git.example.com/acme/monorepo",
  "api_url": "https://git.example.com/acme/monorepo/api" }
```

Ref-level summary: head (`null` when unborn), ref counts from binary searches
over the sorted refs, URLs. `404` for an unknown repo. Cache: SWR + `ETag: "<head sha>"`.
`PUT` creates the repository (write permission; `201`/`200`), `DELETE`
removes it (admin permission) — the same handlers as `PUT|DELETE /{owner}/{repo}`.
The `201` and `GET …/settings` have the header `Walgit-Storage-Id`: the storage ID of the repository, or `none` for a
repository without one. `DELETE …?storage_id=<value>` removes only the repository with this value: `412` if the name
has another repository, `404` if it has none, `400` for an empty, malformed or repeated value. Without the parameter,
`DELETE` removes the repository that has the name at that time.
`GET|PUT|DELETE …/policy` is the repository's own push policy document (`docs/POLICY.md`; `GET` of none = the
empty document). `GET …/policy/effective` → `{layers: [{source, policy}]}`, every document a push is judged
against in evaluation order: `{"source": "baseline", …}` only when the host has a `[policy] baseline`, then
`{"source": "repository", …}` (the `GET …/policy` document). An update must pass every layer. `no-store`.

`GET|PUT|DELETE /{o}/{r}/api/settings` (D24, 2026-08-21) is the repository's **settings in the WAL**: a TOML document
restricted to `[refs]`, `[packfile_uri]`, `[maintenance]`, `[packs]`, `[upstream]` and `[contents]`, merged over the
host's config (`effective config`).
`GET` → `{revision, author, updated_at, message, toml}` (`revision: 0` = none). `PUT` body = the TOML
(`?message=` optional), validated against the serving host's build — 400 with the reason and nothing published
on failure; 200 `{revision}`. `DELETE` publishes an empty document. `GET …/settings/effective` → the effective
allowed sections as TOML (`application/toml`; no host secrets,
no `token_env`); `GET …/settings/history` → `{min_seq, entries:[{seq,revision,author,message,
at,toml}]}` from the live log (older changes are folded into checkpoints). All `no-store`; PUT/DELETE need
**admin** (`tokens[].admin` or oidc `admin_emails`/`admin_domains`; `mode = none` is admin on loopback).
Every instance sees a new revision on its next refs-level sync (no extra round trip: the document rides
inline on `manifest.pb`). CLI: `walgit repo settings show|set|clear|history`.

Settings tab helpers (`/{o}/{r}/api/settings…`, all `no-store`): `GET …/settings/describe` → `{settings, sections,
maintenance:
{checkpoints,interval_secs,this_host:{name,serves,maintains,disk,max_pack_bytes,cache_budget_bytes,roles}}, packs{enabled,fold_when_fresh_packs_reach,fold_when_max_age_secs,segment_max_bytes,freeze_when_settled_secs},
upstream:{git,lfs,token_env:bool,follow:[refs],follow_interval_secs,last_round:{at,outcome: in-sync|published|refused|failed,
detail,upstream:{ref:oid},ours:{ref:oid}}|null} (D33; last_round = this instance's last follow round),
fields:[{key,value,host_value,source: host|setting}], head_seq}`; `POST …/settings/validate` (body TOML) → the same
shape for the *would-be* effective config with `ok: true`, or `{ok: false, errors[]}` (nothing published);
`POST …/policy/validate` (body policy JSON) → `{ok, errors[], rules, groups, protect}`; `POST …/policy/dry-run?last=N`
(body policy JSON, empty = the saved policy) → the policy evaluated, after the host baseline as receive-pack would
(a baseline denial reads `rejected by baseline rule '<name>'`), against the last N PUSH entries of the live log
(`{pushes, allowed, denied, results:[{seq,at,principal,atomic,refs:[{name,ok,reason,force}]}]}`; force = non-ancestor
update; only a `protect` rule in the policy or the baseline needs it, and the dry-run then downloads absent packs).
SDK: `repo.settings.{get,put,delete,effective,history,describe,validate}`, `repo.policy.{validate,dryRun}`.

### `GET /{owner}/{repo}/api/refs`

```json
{ "head": { "name": "main", "sha": "807d45a6…" } }
```

**O(1) by design**: only the default branch (`HEAD` symref target and the
commit it points at). `"head": null` when HEAD is unborn → the UI shows the
"Setup" empty-repo box. No branch/tag arrays here — a repo with a
million refs must answer this as fast as one with three. Fetched once per
repository visit. Cache: SWR + `ETag: "<head sha>"` → `304`.

### `GET /{owner}/{repo}/api/refs/{branches|tags}?prefix=&q=&after=&n=`

One **name-sorted page** of one namespace, for the branch/tag picker.

```json
{ "refs": [ { "name": "2-5-stable", "sha": "46b7fd29…" }, … ], "more": true }
```

- `prefix`: path prefix under the namespace (`refs/heads/<prefix>/`), lets a
  server use a pattern instead of a scan. `q`: case-insensitive substring
  filter on the short name (the picker sends this per keystroke,
  debounced). `after`: name cursor — return names strictly greater (byte
  order) than it. `n`: page size (walgit: default 100, max 1000).
- Sorted by name ascending (byte order — `git for-each-ref --sort=refname`);
  tag `sha` is the peeled commit. `more` = at least one further match
  exists. `[]` when none. Unknown namespace → `404`.
- **SSE option**: with `Accept: text/event-stream` the same page streams as
  `event: ref` / `data: {"name","sha"}` per ref, terminated by
  `event: done` / `data: {"more":bool}` (this predates §2b and keeps its own
  packet names), so a client can paint progressively while the server is
  still walking refs. The bundled UI's branch/tag picker uses this SSE form
  (painting matches as they arrive, aborting on the next keystroke); walgit
  writes each event as soon as it is found (no buffering, `X-Accel-Buffering:
  no`, never compressed). Either way the server must stop walking after `n`
  matches.
- Cache: SWR (same ETag rule as `refs` if you can produce one cheaply; walgit
  sends SWR without ETag here).
- Implementers: cache pages in an LRU keyed by the full query + the repo's
  ref-state version; the picker's typical traffic is the same handful of
  queries repeated.

### `GET /{owner}/{repo}/api/resolve/{rest...}`

```json
{ "ref": "feature/x", "sha": "5ed435d9…", "path": "src/main.go", "kind": "branch" }
```

The ref/path split of §3 plus dereference. `kind` is `branch | tag |
commit`. `404` (plain text) if nothing resolves. Cache: SWR + `ETag:
"<sha>"` → `304`. This is the one request the UI makes per navigation
that depends on ref state; make it cheap and cache it hard.

### `GET /{owner}/{repo}/api/tree/{ref}/{path}`

Directory listing (one round trip for the repo home).

```json
{
  "ref": "main",
  "sha": "807d45a6…",
  "path": "proto",
  "entries": [
    { "name": "pb", "type": "tree", "mode": "040000", "size": -1, "sha": "…" },
    { "name": "gitwal.proto", "type": "blob", "mode": "100644", "size": 4821, "sha": "…" }
  ],
  "commit": { …Commit… },
  "readme": { "name": "README.md", "contents": "# …" }
}
```

- `path` is `""` for the root. Trailing/leading slashes ignored.
- `entries`: sorted **directories first**, then by name (byte order).
  `type` is `blob | tree | commit` (submodule). `mode` is the git mode
  string. `size` is `-1` for trees/submodules. `[]` for an empty tree.
- `commit` (optional): the newest commit touching `path` on `ref`
  (`git log -1 ref -- path`); shown in the tree header. Omit if unknown.
- `readme` (optional): contents of the first entry named (case-insensitive)
  `README`, `README.md`, `README.markdown`, `README.txt`, `README.rst`, only
  if valid UTF-8, its size is known and not above the size limit (walgit's
  limit is 2 MiB; the limit is the server's choice). Rendered as Markdown under
  the listing. A README above the limit stays in `entries` with its `size`, so
  a client can see that it exists. A README whose read needs more memory than
  `server.max_decode_bytes` is absent in the same way. If the memory of other
  reads is not free after 60 seconds, the answer is `503` with `Retry-After`.
- If the server cannot read a size, the newest commit or the README at this
  time, the answer is still `200`: the `size` is `-1`, or `commit` or `readme`
  is absent. This answer has `Cache-Control: no-store` and no ETag, also for a
  full sha, so the next request reads the objects again.
- `404` if `ref` is unknown or `path` is not a tree (e.g. a blob path).
- `{ref}` may be a name (resolved per §3; response SWR + ETag) or a full sha
  (response **immutable**). The UI always sends the sha. `sha` in the
  response is the resolved commit.

### `GET /{owner}/{repo}/api/files/{commit}/{path}?n=&after=&timeout_seconds=`

All files below one directory, also those in its subdirectories. Needs the read
permission and changes nothing. The SDK has no method for it.

- `{commit}`: a full lowercase commit ID, not a name of a ref.
- `{path}`: a directory. Without it, the list starts at the root. `/` at its
  start and end has no effect. Percent-encode each byte that a URL cannot have;
  the bytes do not have to be UTF-8.
- `n`: 1 to 10,000 entries, default 10,000. A smaller `n` reads fewer trees.
- `after`: the `next` of the page before.
- `timeout_seconds`: 1 to 60, default 10. It includes the sync of the packs.

```json
{
  "commit": "807d45a6…",
  "path": "proto",
  "entries": [
    { "path": "proto/gitwal.proto", "mode": "100644", "type": "blob", "id": "…", "size": 4821 },
    { "path": "proto/vendor", "mode": "160000", "type": "commit", "id": "…", "size": null }
  ],
  "next": "cHJvdG8vdmVuZG9y"
}
```

- `entries` has files (`100644`, `100755`), symbolic links (`120000`) and
  submodules (`160000`, `type` is `commit`). A directory has no entry. A link is
  one entry, and the list does not follow it.
- `path` is the complete path from the root. If it is not UTF-8, the object has
  `path_base64` (standard base64 of the exact bytes) in place of `path`. The same
  applies to the `path` of the answer.
- The sequence is the byte order of the complete paths, as in
  `git ls-tree -r <commit>`.
- `next` is `null` on the last page. Else send it as `after`, with the same commit
  and path. **A page can have fewer than `n` entries and still have a `next`**,
  because a page also ends at 8 MiB of paths.
- `size` is the size of the full content. It is `null` for a submodule, and for an
  absent content whose size is not known. A content that `[contents]` of the
  settings refused has its size.
- A directory without files gives `200` with `entries: []`.

A page is **immutable** if the size of each content is known. A page with an
unknown size has `Cache-Control: no-store`, because a later fetch or push can
bring the content.

The pages together are the complete list. A tree that is absent or damaged fails
the request, and the answer never has a shorter list. A page examines only the
trees that it reads, so damage in a later directory fails a later page. An error is
plain text.

| Status | When |
|---|---|
| 400 | The commit ID, a parameter or a `%` sequence is not valid, or `after` is not below `{path}` |
| 401, 403 | No read permission |
| 404 | The repository, the commit or the directory does not exist. The text names which one. The path of a file is not a directory |
| 500 | An object, a pack or an index is damaged or absent, a tree is not sorted, a path has more than 8 KiB, or the entries of a directory and of the directories above it need more than 64 MiB of memory |
| 503 | All 4 places that the callers of a process share are in use, the time is over, the store asks for a retry, or the packs changed during each of 3 attempts. `Retry-After: 15` |

### `GET /{owner}/{repo}/api/blob/{ref}/{path}[?raw]`

```json
{ "ref": "main", "sha": "807d45a6…", "path": "src/main.go", "name": "main.go", "size": 1234, "contents": "package main\n…" }
```

- Exactly one of: `contents` (UTF-8 text, no NUL bytes), `binary: true`,
  or `too_large: true` (walgit's limit is 2 MiB; the limit is the server's
  choice, the UI just shows "too large"/"binary" with `size`).
- A content that `[contents]` of the settings refused is not in the repository.
  The answer is 200 without `contents`, with the `size` of the full content, and
  with `too_large: true` or `binary: true` as the reason. It has
  `Cache-Control: no-store` and no ETag, also for a sha and with `?raw`, because
  a later content fetch can bring the content. A content that is absent for
  another reason, for example an excluded path, gives `404`.
- `?raw`: when `contents` exists, respond `200 text/plain; charset=utf-8`
  with the bytes instead of JSON (the "Raw" link). Binary/too-large still
  return the JSON shape.
- The read shares the memory limit `server.max_decode_bytes` with
  `POST /{owner}/{repo}/api/blobs` and with the README of a tree. A content whose read needs more than the complete
  limit gives `500` with this reason. A read that waits 60 seconds for the memory of
  other reads gives `503` with `Retry-After`. A large read that waits holds back later
  small ones.
- A damaged content gives `500` if the repository has no good copy. The server log has
  the reason.
- Markdown (`.md`, `.markdown`) and README blobs get a Preview/Code toggle
  client-side; no server involvement.
- `404` if unknown ref or path. Cache: as tree (`{ref}` sha → immutable;
  name → SWR + ETag). `?raw` follows the same rule.

### `GET /{owner}/{repo}/api/commits?ref=&path=&skip=&n=`

Linear history page.

```json
{ "ref": "main", "sha": "807d45a6…", "commits": [ …Commit… ], "more": true }
```

- `ref`: a full sha (what the UI sends; response **immutable**) or a
  branch/tag/revision name (resolved per §3; response SWR + ETag); default
  `HEAD`. `path`: optional, limits to commits
  touching it (`git log ref -- path`); `""`/absent = whole history.
- `skip` (default 0) and `n` (default 35, server may cap; walgit caps at
  200). `more` is true when at least one more commit exists after this page
  (walgit asks for `n+1`). Pagination in the UI is "Older" → `skip +=
  commits.length`.
- Order: `git log` default (reverse chronological, topo where needed).
- `commits` is `[]` (never null) for an empty result; unknown ref → 404.

`Commit`:

```json
{
  "sha": "33419c76…",
  "parents": ["f6ef950…"],
  "author": "Jane Doe", "author_email": "jane@…", "author_date": "2026-08-19T11:55:42-04:00",
  "committer": "Jane Doe", "commit_date": "2026-08-19T11:55:42-04:00",
  "subject": "first line",
  "body": "rest of the message WITHOUT the trailer block, trailing newlines trimmed, \"\" if none",
  "trailers": [ { "key": "Merge-Queue-Pull-Request", "value": "42" }, { "key": "Co-authored-by", "value": "Jane <jane@…>" } ]
}
```

`parents` is `[]` for a root commit. `trailers` are the git trailers of the message
(`git interpret-trailers --parse` rules: the `Key: value` lines of the last paragraph,
continuation lines folded, in order; `[]` when the last paragraph is prose) — `body` is
the message with that block removed. Repo-agnostic; the UI knows a small table of keys
(merge-queue CI / people) for grouping and linking. The UI groups the
list by `commit_date` day and shows `subject` + `author`.

### `GET /{owner}/{repo}/api/commit/{sha}`

```json
{
  "commit": { …Commit… },
  "stats": [ { "path": "server.go", "additions": 12, "deletions": 3 } ],
  "patch": "diff --git a/server.go b/server.go\n…"
}
```

- `{sha}` may be any revision git resolves to a commit (full/short sha,
  ref). `404` if not found. Full 40-hex sha → **immutable**; anything else
  → SWR + `ETag: "<full sha>"`.
- `stats`: `git show --numstat` order; `additions == deletions == -1` for
  binary files. Renamed files appear once (`-M`) with the new path. `[]`
  for an empty commit.
- `patch`: the **unified diff** of the commit against its first parent
  (against the empty tree for root commits: `--root`), `--no-color`,
  `--no-ext-diff`, rename detection on, default context. Parsed
  client-side by `@pierre/diffs` `parsePatchFiles(patch, sha)` and rendered
  unified/split; the `diff --git a/… b/…` headers must be present so file
  boundaries and names are detected. The UI anchors files by `stats[].path`
  matching the parsed file name, so use the same paths in both.
- Merge commits: diff against the **first parent** (GitHub semantics;
  walgit passes `--diff-merges=first-parent`). Do not return a combined
  (`diff --cc`) patch or an empty patch with non-empty `stats`.

### `GET /{owner}/{repo}/api/overview` — optional, walgit-specific

Backs the "WAL" tab. Not needed by Code/Commits pages; a host without a
WAL should return `404` (the tab then shows the error text). Shape is in
`api.ts#Overview` / `struct Overview` in `crates/walgit-server/src/web/ui.rs`: `repo`, `clone_url`, `hostname`,
`health{status: ok|degraded|error, issues[], deep, suggestions[{op, params?, reason, auto?}]}` — `deep` is the
last connectivity audit as recorded in the store (`fsck.pb`, any maintainer), `auto` says how/when the
maintainer loop performs a suggestion by itself (absent = a human must) — `manifest{version,
next_seq, min_seq, segments[], tail_entries, entries,
packset?, last_push?}`, `local{version, next_seq,
bootstrap, reconciled, size_bytes}`, `packs{live, live_bytes, pushes}`,
`maintenance{maintainers[{host, disk, max_pack_bytes, last_pass_age_secs, alive, passes, last_unit}], orphaned,
base_request?{request, state: open|served|failed, error?, age_secs?, lost_attempts, max_lost_attempts}}` —
`base_request` is the last request for a base rebuild, absent if there was none —
`compactions[]`, `node{…counters}`. Arrays `[]` when empty.

### `POST /{owner}/{repo}/api/content-fetch`

Fetches refs of a remote in two steps: first the commits and trees, then only
the selected file contents. Needs the write permission. The SDK has no method
for it, because the body can have a credential.

```json
{
  "remote": "https://git.example.org/o/r.git",
  "credential": { "kind": "https_token", "username": "robot", "token": "…" },
  "refs": [
    {
      "name": "refs/heads/main",
      "sha": "<commit>",
      "expected_old": "<commit>",
      "content_from": "<commit>",
      "rewrite": "stage"
    }
  ],
  "paths": ["src/**", "!src/generated/**"],
  "limits": { "max_bytes": 1073741824, "timeout_seconds": 600 }
}
```

- `remote`, `credential`: as for `POST /api/v1/remote-refs`.
- `refs`: 1 to 1000 entries with different names. `HEAD` and names below
  `refs/staging/` are errors.
  - `sha`: the new commit. The remote must have it, or it must be here already.
  - `expected_old`: the present commit of the ref. `""`: the ref must not exist.
  - `contents`: `true` (default) or `false`. With `false`, the ref gets its
    commits and trees, but no contents.
  - `content_from`: the first commit with contents. It is `sha` or an ancestor
    of `sha`. The contents of older commits can be absent. It is necessary,
    but with `contents: false` it is an error.
  - `rewrite`: what to do with a move that is not a fast-forward. Each move of a
    tag is such a move. `stage` (default) or `accept`, see below.
- `paths`: which files get their contents. Without the field, the saved list of
  the repository applies. A new list applies to all refs of earlier fetches.
  If the settings have `contents.paths`, a file needs a permitted path in both
  lists.
- `limits`: can only decrease `content_fetch.max_bytes` and
  `content_fetch.timeout` of the host.

The answer is always a stream (§2b). One publish changes the refs, the objects
and the record of the absent contents, so an error changes nothing. `result`:

```json
{
  "task": { "kind": "content-fetch", "ok": true },
  "value": {
    "seq": 7,
    "refs": [{ "name": "refs/heads/main", "sha": "<commit>", "result": "updated" }],
    "bytes": 48213,
    "blobs_fetched": 12,
    "absent_count": 340
  }
}
```

`result` of a ref is `updated`, `staged`, `unchanged` or `skipped`. `skipped` is
a tag that does not lead to a commit: the fetch changes nothing for it. `bytes` is
the size of the new pack, `absent_count` is the number of absent contents in the
repository.
It includes the contents that `[contents]` of the settings refused. They are no
error, and a later fetch asks for them again only if the rule changed.

A move that is not a fast-forward replaces history:

- With `stage`, the ref does not move, and its result is `staged`. The ref
  `refs/staging/<name without refs/>` gets `sha`, for example
  `refs/staging/heads/main`. It has the commits and trees, but no new contents,
  and the fetch does not examine `content_from`. A later `stage` replaces it.
- With `accept`, the ref moves and gets its contents from `content_from` on. The
  same publish deletes the staging ref.
- A fast-forward and a new ref also delete the staging ref. A fetch of the
  present commit keeps it.
- The ref policy treats a move with `accept` as a force push. It also applies to
  the name of the staging ref. A protected branch does not stop a `stage`.

A ref can change between the two kinds. With `contents: false`, the stored
contents stay, and only new ones are absent. A later entry with `content_from`
gets the missing ones, also at the same commit.

An error before the start of the task is plain text with the status. A later
error is the `error` packet with the same status and text, `<code>: <reason>`.
It never has a credential or text from the remote.

| Status | Code | When |
|---|---|---|
| 400 | `invalid_request` | The body, a ref, a path pattern or a limit is not valid; `contents` and `content_from` do not agree; `sha` is not a commit (a tag gets `skipped`); `content_from` is not in the history of `sha` |
| 403 | | No write permission |
| 403 | `policy_refused` | The ref policy refuses the named refs |
| 404 | | The repository does not exist |
| 409 | `ref_conflict` | The named ref is not at `expected_old` |
| 409 | `fetch_running` | A different fetch runs for this repository |
| 409 | `record_conflict` | Other writers changed the record in each of 10 attempts |
| 413 | `limit_exceeded` | A body above 1 MiB, or the received files, the joined pack or the result are above `max_bytes` |
| 422 | `remote_refused` | As for `POST /api/v1/remote-refs` |
| 422 | `filter_unsupported` | The remote ignores the filter and sends all contents |
| 500 | `internal` | The cause is only in the log of the host |
| 502 | `remote_auth_failed`, `remote_host_key_mismatch`, `remote_not_found`, `remote_unreachable`, `remote_tls_failed` | As for `POST /api/v1/remote-refs` |
| 502 | `remote_failed` | As for `POST /api/v1/remote-refs`, or the received objects are not valid |
| 502 | `required_blob_absent` | The remote did not send the named contents |
| 503 | `draining`, `wrong_host` | The host stops, or it does not write this repository. `Retry-After: 15` |
| 504 | `limit_exceeded` | The time is over. It includes the wait for one of the 4 places that all callers of a process share. |

A host that stops also interrupts a running fetch. Then the summary of the task
starts with `interrupted`, and the client sends the request again.

A push can also bring an absent content. It stores each sent content that has a
permitted path in the history of a pushed ref and that `[contents]` permits. The
record then no longer names it. The client sends the content in the pack of a
request to `git-receive-pack`:

- The ref already has the commit: one command whose old and new ID are this
  commit, and a pack with the contents (`git pack-objects`).
- The ref is new or gets a new commit: the usual command. The pack also has the
  absent contents.

`git push` cannot do this: it sends no request for a ref that has the commit,
and it leaves out the contents of the commits that the server has. The report is
`ok <ref>` also for a pack without the contents, so read a content to be sure,
for example `GET /{owner}/{repo}/api/blob/<ref>/<path>?raw`.

### `GET|POST /{owner}/{repo}/api/unused-contents`

A repository keeps each content that it got, also when no ref needs it any more.
With this route, an administrator names the refs that keep their contents. Each
other present content gets a mark. The SDK has no method for it.

A mark changes no read, and the content stays readable. A push or a fetch that
needs a content removes its mark in the same publish. A push that sends a content
with a permitted path in the history of its refs also removes the mark. Without a
request, no content gets a mark, for example after a force push.

A push that sends absent or marked contents searches the history of its refs for
them, from the newest commit. If one of them has no permitted path there, each
attempt of the push reads the complete history, up to the time limit of the push.

`GET` needs the read permission. It gives the present numbers (`no-store`):

```json
{
  "state": 71,
  "marked": { "objects": 4, "stored_bytes": 20480 },
  "oldest_unused_at": "2026-12-29T10:00:00.000Z",
  "expiring": { "packs": 0 }
}
```

`state` changes with each change of a ref, of the kept contents or of the marks.
`oldest_unused_at` is `null` without a mark. `expiring` counts the packs with
deleted contents whose bytes are still in the store.

`POST` needs the admin permission:

```json
{
  "state": 71,
  "dry_run": false,
  "refs": [
    { "name": "refs/heads/main", "sha": "<commit>", "starts": ["<commit>"] },
    { "name": "refs/tags/v1", "sha": "<tag or commit>", "keep": "commit" }
  ]
}
```

- `state`: the number from `GET`.
- `dry_run`: with `true`, the answer has the numbers, and nothing changes.
- `refs`: at most 10000 entries with different names. The body has at most 4 MiB.
  - `sha`: the present value of the ref.
  - `starts`: 1 to 100 commits in the history of the ref. The ref keeps the files
    of each start and the contents of each later commit. Not for a tag.
  - `keep`: `commit` keeps the files of the present commit. `all` keeps the
    contents of the complete history.
  - Each entry has either `starts` or `keep`.

The effect depends on the source of the ref:

| Ref | In the request | Kept contents |
|---|---|---|
| From a content fetch | Named | Those of `starts` or `keep` |
| From a content fetch | Not named | None. Its commits and trees stay |
| Only from pushes | Named or not | All, because the repository can have the only copy |
| To a blob, a tree or a tag of one | Named with `keep`, or not named | All contents of its target |

With more than one start, a commit that is not after a start can be without
contents, also if it is an ancestor of another start. The request also marks the
contents of commits that no ref reaches, for example after a force push.

Send a request in this sequence. Before step 1, wait for the answer of each fetch
that you sent. A fetch that changes nothing can end before you read `state`, and
its answer comes later. The request then gets no `state_changed`. If its `starts`
are later than the `content_from` of this fetch, it marks contents that the fetch
asked for.

1. Read `state` with `GET`.
2. Collect the refs and their present values.
3. Send the `POST`.
4. After `state_changed`, start again at step 1. The server does not repeat the
   request, because only the caller knows if its list is still correct.

The first request on a repository always gets `state_changed` one time: `state`
is then 0, and this request starts the number. A dry run does not start it.

The answer is a stream (§2b). The `value` of its `result`:

```json
{
  "dry_run": false,
  "state": 72,
  "marked": { "objects": 4, "bytes": 65536, "stored_bytes": 20480 },
  "new_marks": 3,
  "removed_marks": 1,
  "refs_without_contents": 1
}
```

`refs_without_contents` counts the refs that this request leaves without contents.
A content that already has a mark keeps the time of its first mark. No answer and
no task has an object ID, a path or a ref name. An error changes no mark. Its
form is that of a content fetch, `<code>: <reason>`.

| Status | Code | When |
|---|---|---|
| 400 | `invalid_request` | The body is not valid, or a start is not in the history of its ref |
| 403 | | No admin permission |
| 404 | | The repository does not exist |
| 409 | `state_changed` | `state` or the value of a named ref is not the present one |
| 409 | `content_absent` | A named ref would keep contents that are absent. Fetch the ref with this start as `content_from`, then start again |
| 409 | `mark_running` | A different request runs for this repository |
| 409 | `too_many_contents` | The list of the marks would be larger than 256 MiB |
| 413 | `limit_exceeded` | A body above 4 MiB |
| 500 | `incomplete` | The calculation did not complete, for example after 1 hour or because the host stops. The text names the step |
| 503 | `draining`, `wrong_host` | As for a content fetch |

### `POST /{owner}/{repo}/api/reached-commits`

Names the given commits that a selected ref reaches. Needs the read permission
and changes nothing. The SDK has no method for it.

```json
{
  "commits": ["<commit>", "<commit>"],
  "refs": ["refs/heads/", "refs/tags/v1"],
  "timeout_seconds": 5
}
```

- `commits`: at most 10,000 full object IDs.
- `refs`: 1 to 1000 values. A value with `/` at its end is a prefix, each other
  value is an exact full name. A name without a ref selects nothing. `refs/`
  alone is an error, because it also selects private and staged refs.
- `timeout_seconds`: 1 to 60, default 10. It includes the sync of the packs and
  the wait for one of the 4 places that all callers of a process share.

```json
{ "reached": ["<commit>"] }
```

`reached` has the sequence of the request, without duplicates. The commit of a
ref counts as reached, and an annotated tag counts with its commit. The ID of a
tag, a tree or a blob is never in the list.

A commit that is not in `reached` is not reached or not in the repository. An
error never means "not reached": a damaged object, a limit or a failure of the
store fails the complete request. The answer is plain JSON with `no-store`, and
an error is plain text.

The route does not examine the complete repository. If a commit is absent, but a
present commit names it as its parent, the repository is damaged. The request
finds this damage only if the walk for another given commit must read the absent
one. Without such a walk, the absent commit is not in `reached`, and the request
succeeds.

| Status | When |
|---|---|
| 400 | The body, an ID, a ref or `timeout_seconds` is not valid |
| 401, 403 | No read permission |
| 404 | The repository does not exist |
| 413 | `limit_exceeded`: a body above 1 MiB, or too many commits or refs |
| 500 | An object, a pack or an index is damaged or absent, or the store failed |
| 503 | The host does not serve the repository, the store asks for a retry, or the packs changed during each of 3 attempts. `Retry-After: 15` |
| 504 | `limit_exceeded`: the time is over. A sync that already runs continues, so a later request can succeed |

### `POST /{owner}/{repo}/api/blobs`

The contents of many blobs in one streamed answer. Needs the read permission and
changes nothing. The SDK has no method for it.

```json
{ "blobs": ["5b1d…", "e69d…"], "max_blob_bytes": 1048576, "timeout_seconds": 10 }
```

- `blobs`: 1 to 1000 full lowercase object IDs. A repeated ID gives one result, at
  its first position.
- `max_blob_bytes`: 1 to 16,777,216 (16 MiB), which is also the default.
- `timeout_seconds`: 1 to 60, default 10. It starts when the server has the complete
  body, and it includes the sync of the packs. Only `server.request_timeout` limits
  the time for the body.
- The body has at most 1 MiB. An unknown field gives `400`.

The answer is `application/octet-stream`. It has one result for each ID, in the
sequence of the request, and then the end line. A result is a line of JSON. After
an `ok` line come exactly `size` raw bytes and one line feed:

```
{"id":"5b1d…","status":"ok","size":6}
hello

{"id":"e69d…","status":"absent"}
{"end":true,"results":2}
```

| `status` | Other fields | Meaning |
|---|---|---|
| `ok` | `size` | The content follows. The server compared it with its ID |
| `absent` | | The repository does not have this object |
| `refused` | `size`, `reason` (`too_large`, `binary`) | `[contents]` of the settings refused this content |
| `too_large` | `size` | The content is larger than `max_blob_bytes` |
| `too_costly` | `size` | The repository has the content, but its read needs more memory than `server.max_decode_bytes`. A repeat gives the same result |
| `not_a_blob` | | The ID names a commit, a tree or a tag |
| `not_sent` | `reason` (`bytes`, `time`) | No statement about the object. Send the ID again |

- **Read exactly `size` bytes.** Do not search for a line feed: a content can have
  bytes that look like a result or like the end line.
- **An answer without the end line is broken.** After the first byte, an error
  closes the connection. The complete results before it are correct, but a missing
  result says nothing about its object.
- **`not_sent` never means `absent`.** One answer has at most 32 MiB of contents.
  After this limit (`bytes`) or the time limit (`time`), all later IDs are
  `not_sent`. The first result is never `not_sent`, so a caller that repeats these
  IDs always makes progress.
- `absent` and `refused` are correct for the state at the start of the read. A
  later push or fetch can bring the content.
- `too_large`, `too_costly` and `not_a_blob` come from the headers of the object. The
  server does not load the object, so it does not compare it with its ID.
- A small content can be `too_costly`: a pack can store it as a delta of a large
  object, and the read needs both. A content below the limit can wait for the
  memory of other reads, until the time limit. A large read that waits holds back
  later small ones.
- A damaged content is an error of the answer if the repository has no good copy:
  `500` before the first result, and a broken answer after it.
- The answer is `no-store` and has no compression. A caller can keep an `ok`
  content by its ID, because the ID names exactly these bytes.
- A client that reads slowly loses its answer 5 minutes after the time limit. It
  keeps its place until then.

An error before the first result is plain text:

| Status | When |
|---|---|
| 400 | The body is not valid, `blobs` is empty, an ID is not a full lowercase ID, or a limit is out of its range |
| 401, 403 | No read permission |
| 404 | The repository does not exist |
| 413 | `limit_exceeded`: a body above 1 MiB, or more than 1000 IDs |
| 500 | An object, a pack or an index is damaged or absent, or the store failed |
| 503 | All 4 places that the callers of a process share are in use, the time is over before the first result, the host does not serve the repository, the store asks for a retry, or the packs changed during each of 3 attempts. `Retry-After: 15` |

This route gives no `504` at its time limit.

### Service routes (not for the browser)

`POST /_events/notify` is the events bridge's wake-up (`docs/EVENTS.md`): the
Pub/Sub push envelope of a GCS notification; ID-token authenticated
(`require_read`), `404` on instances without the `events` role, `200` (+ a
JSON report for a manifest finalize), `503` when the sink failed (so Pub/Sub
redelivers). Never cached, never served to the SPA.

## 5. Consistency and cost expectations

- **Every screen is O(1) requests** — exactly two: `resolve` (tiny, SWR +
  ETag, the only ref-dependent call) plus one **sha-addressed, immutable**
  endpoint — tree, blob, or commits page; commit detail is one immutable
  call. `refs` is one extra tiny call per repository visit; owner and repo
  lists are one request each. No per-row fetches: the tree response carries
  its latest commit and README, the commit response carries numstat and
  patch, the commits page carries its own `more` flag. The branch picker
  asks for one server-filtered page per keystroke, never the whole list.
- **Cost must not scale with ref count** anywhere on the hot path: `refs`
  is O(1), `resolve` is O(path segments), ref lists are O(page). The only
  O(refs) work allowed is a bounded scan inside one ref-list page, and
  even that should hide behind an LRU.
- A server should answer each endpoint in a handful of batched git
  invocations (tree = `ls-tree` + `log -1` + maybe `cat-file`; commit =
  `log -1` + `show`), never one process per entry — and should cache
  sha-addressed JSON in an LRU, since it can never go stale.
- Reads must be as fresh as a `git fetch` from the same host would be:
  after a push is acknowledged, the next API call (any node) reflects it.
- `GET /{owner}/{repo}/packfiles/{checksum}.pack` and `.idx` also give a pack that
  a compaction replaced. If such a pack has a deleted content, it gives `404` after
  `maintenance.deleted_contents_retention`. A new `git fetch` gets the present packs.
- Writes on the JSON surface need a token with the matching permission:
  write for `PUT /{o}/{r}/api` (create), `POST …/ops/{op}`,
  `POST …/content-fetch`, `POST /api/v1/remote-refs` and
  `POST /api/v1/remote-commits`, admin for
  `DELETE /{o}/{r}/api` (also with `?storage_id=`), `POST …/unused-contents`, `PUT|DELETE …/policy` and `PUT|DELETE …/settings`
  (D24: write is push, not admin). Content moves over git
  (`git-receive-pack`) and LFS, never through JSON.

## 6. Minimal conformance checklist

```
GET /api/v1                                     → 200 {name, version:1, base, browser_base=/api-browser/v1, sdk, docs, auth, endpoints}
GET /api/v1/me                                  → 200 {principal,write,anonymous} | 401; no-store
GET /api/v1/owners                              → 200 [..]   ([] when empty)
GET /api/v1/owners/nobody/repos                 → 200 []
POST /api/v1/remote-refs {"remote": "https://…"} → 200 {head,refs:[{name,sha,peeled}]}; no-store | 403 without the write permission
POST /api/v1/remote-commits {"remote","entries":[{sha,ref?}]} → 200 {entries:[{sha,exists,ref?,ref_commit?,contained?}],bytes}; no-store | 403 without the write permission
POST /o/r/api/content-fetch {"remote","refs":[…]} → 200 event stream | 400 invalid_request | 403 without the write permission
GET /o/r/api/unused-contents                    → 200 {state,marked,oldest_unused_at,expiring}; no-store
POST /o/r/api/unused-contents {"state","dry_run","refs":[…]} → 200 event stream | 400 invalid_request | 403 without the admin permission
POST /o/r/api/reached-commits {"commits":[…],"refs":["refs/heads/"]} → 200 {reached:[…]}; no-store | 400 for the prefix refs/
GET /o/r/api/files/<sha>/include?n=100          → 200 {commit,path,entries:[…],next}; immutable | 404 for a path of a file
POST /o/r/api/blobs {"blobs":[…]}               → 200 application/octet-stream; no-store | 400 for an empty list
GET /o/r/api                                    → 200 {owner,name,full_name,head,branches,tags,clone_url,html_url,api_url}; SWR + ETag "<head sha>"
GET /o/r/api-browser/refs                           → same handlers (browser lane)
OPTIONS /api/v1/… (Origin ∈ cors_origins)       → 204 + Access-Control-Allow-{Origin,Credentials,Methods,Headers}
GET /api/v1/… (Origin ∉ cors_origins)           → 200, no CORS headers; DELETE/PUT/POST → 403
GET /repos.js                                   → 200 text/javascript; ETag; no-cache; unauthenticated
GET /o/r/api/refs                               → 200 {head:{name,sha}|null}; ETag; If-None-Match → 304   (browser lane: /o/r/api-browser/refs)
GET /o/r/api/refs/branches?n=3                  → 200 {refs:[3],more}; SWR
GET /o/r/api/refs/branches?q=stab&after=1-x&n=2 → filtered, after cursor
GET /o/r/api/refs/tags   (Accept: text/event-stream) → event: ref … event: done
GET /o/r/api/resolve/feature/x/dir              → 200 {ref:"feature/x",sha,path:"dir",kind:"branch"}; SWR+ETag
GET /o/r/api/resolve/nope/x                     → 404 text/plain
GET /o/r/api/tree/<sha>                         → 200 {ref,sha,path:"",entries,commit?,readme?}; immutable
GET /o/r/api/tree/main                          → 200 same shape; SWR + ETag "<sha>"
GET /o/r/api/tree/<sha>/README.md               → 404 (blob, not tree)
GET /o/r/api/blob/<sha>/README.md               → 200 {contents}; immutable
GET /o/r/api/blob/<sha>/README.md?raw           → 200 text/plain; immutable
GET /o/r/api/commits?ref=<sha>&path=&skip=0     → 200 {ref,sha,commits,more}; immutable
GET /o/r/api/commit/<sha>                       → 200 {commit,stats,patch}; immutable
GET /o/r/api/commit/<sha[:8]>                   → 200; SWR + ETag "<full sha>"
GET /o/r/api/commit/deadbeef                    → 404 text/plain
GET /o/r/tree/main/anything                              → 200 index.html
GET /o/r/settings                                        → 200 index.html  (JSON is /o/r/api/settings)
```
