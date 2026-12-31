//! `POST /{owner}/{repo}/api/blobs`: the contents of many blobs in one streamed answer. The
//! route changes nothing.
//!
//! "Absent" needs a proof. An error is thus an error of the complete request, or it breaks
//! the answer before its end line.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use bytes::Bytes;
use futures::Stream;
use gix_hash::ObjectId;
use gix_object::{FindHeader, Kind};
use serde::{Deserialize, Serialize};
use tokio::runtime::Handle;
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, timeout_at};
use walgit_git::pack_contents::{Copy, PackContents};
use walgit_git::reached::{LocalObjects, verify};
use walgit_git::{GitError, LocalRepo, RepoId};
use walgit_proto::v1::PackRef;
use walgit_wal::remote::RemotePacks;
use walgit_wal::{AbsentRecord, ObjectAccess, WalError};

use crate::AppState;
use crate::error::ApiError;
use crate::object_reads::{
    DecodeMemory, PartSize, ReadError, SyncedPacks, git_error, synced_packs,
};
use crate::web::api::REPO_API_BASES;

const MAX_BODY: usize = 1024 * 1024;
const MAX_IDS: usize = 1000;
const MAX_BLOB_BYTES: u64 = 16 * 1024 * 1024;
const MAX_ANSWER_BYTES: u64 = 32 * 1024 * 1024;
const DEFAULT_SECONDS: u64 = 10;
const MAX_SECONDS: u64 = 60;
const MAX_READS: usize = 4;
const PART_BYTES: usize = 64 * 1024;
const PARTS_WAITING: usize = 4;
/// For the send of the last content after the time limit. A client that reads slowly would
/// else keep its place.
const SEND_TIME: Duration = Duration::from_mins(5);

/// A read holds a complete content in memory during its send, so all callers share one limit.
/// [`DecodeMemory`] is the limit for the work before the send.
static READS: Semaphore = Semaphore::const_new(MAX_READS);

// The first content always fits into an answer, so a caller that repeats the `not_sent` IDs
// always makes progress.
const _: () = assert!(MAX_BLOB_BYTES <= MAX_ANSWER_BYTES);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BlobsRequest {
    blobs: Vec<String>,
    #[serde(default)]
    max_blob_bytes: Option<u64>,
    #[serde(default)]
    timeout_seconds: Option<u64>,
}

#[derive(Serialize)]
struct ResultLine {
    id: String,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
}

#[derive(Serialize)]
struct EndLine {
    end: bool,
    results: usize,
}

enum CallError {
    TooLarge(&'static str),
    Api(ApiError),
}

impl From<ApiError> for CallError {
    fn from(e: ApiError) -> Self {
        CallError::Api(e)
    }
}

impl From<ReadError> for CallError {
    fn from(e: ReadError) -> Self {
        CallError::Api(api_error(e))
    }
}

impl From<WalError> for CallError {
    fn from(e: WalError) -> Self {
        ReadError::from(e).into()
    }
}

impl IntoResponse for CallError {
    fn into_response(self) -> Response {
        match self {
            CallError::TooLarge(text) => (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("limit_exceeded: {text}"),
            )
                .into_response(),
            CallError::Api(e) => e.into_response(),
        }
    }
}

fn api_error(e: ReadError) -> ApiError {
    match e {
        ReadError::Time => ApiError::ServiceUnavailable(
            "the read reached its time limit before its first result; retry".into(),
        ),
        ReadError::Api(e) => e,
    }
}

/// The compression layer for web answers must not wrap this router: its predicate accepts
/// the type of this answer.
pub fn router(state: Arc<AppState>) -> Router {
    let mut router = Router::new();
    for base in REPO_API_BASES {
        router = router.route(&format!("{base}/blobs"), post(many_blobs));
    }
    router.with_state(state)
}

async fn many_blobs(
    State(st): State<Arc<AppState>>,
    Path((owner, name)): Path<(String, String)>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if let Err(e) = st.auth.require_read(&headers).await {
        return crate::web::api::auth_err(e).into_response();
    }
    let started = Instant::now();
    let repo = format!("{owner}/{name}");
    let mut requested = 0;
    match start(&st, &owner, &name, body, &mut requested).await {
        Ok((first, parts)) => {
            let answer = Answer {
                first: Some(first),
                parts,
                ended: false,
                log: AnswerLog {
                    repo,
                    requested,
                    started,
                    results: HashMap::new(),
                    bytes: 0,
                    complete: false,
                },
            };
            let headers = [
                (header::CONTENT_TYPE, "application/octet-stream"),
                (header::CACHE_CONTROL, "no-store"),
            ];
            (headers, Body::from_stream(answer)).into_response()
        }
        Err(e) => {
            let response = e.into_response();
            tracing::info!(
                repo,
                ids = requested,
                status = response.status().as_u16(),
                elapsed_ms = millis(started),
                "many blobs"
            );
            response
        }
    }
}

fn millis(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// A request after its checks.
struct Wanted {
    /// In the sequence of the request, without duplicates.
    ids: Vec<ObjectId>,
    max_blob_bytes: u64,
    deadline: Instant,
}

/// `requested` gets the number of IDs in the request, also if the request has an error.
fn wanted(body: &[u8], requested: &mut usize) -> Result<Wanted, CallError> {
    let req: BlobsRequest =
        serde_json::from_slice(body).map_err(|e| ApiError::BadRequest(e.to_string()))?;
    *requested = req.blobs.len();
    if req.blobs.len() > MAX_IDS {
        return Err(CallError::TooLarge("more than 1000 blobs"));
    }
    if req.blobs.is_empty() {
        return Err(ApiError::BadRequest("blobs is empty".into()).into());
    }
    let mut seen = HashSet::new();
    let mut ids = Vec::with_capacity(req.blobs.len());
    for (i, text) in req.blobs.iter().enumerate() {
        let lower = !text.bytes().any(|b| b.is_ascii_uppercase());
        let id = ObjectId::from_hex(text.as_bytes()).ok().filter(|_| lower);
        let id = id.ok_or_else(|| {
            ApiError::BadRequest(format!("blobs[{i}] is not a full lowercase object ID"))
        })?;
        if seen.insert(id) {
            ids.push(id);
        }
    }
    let max_blob_bytes = req.max_blob_bytes.unwrap_or(MAX_BLOB_BYTES);
    if !(1..=MAX_BLOB_BYTES).contains(&max_blob_bytes) {
        let text = format!("max_blob_bytes must be 1 to {MAX_BLOB_BYTES}");
        return Err(ApiError::BadRequest(text).into());
    }
    let seconds = req.timeout_seconds.unwrap_or(DEFAULT_SECONDS);
    if !(1..=MAX_SECONDS).contains(&seconds) {
        return Err(ApiError::BadRequest("timeout_seconds must be 1 to 60".into()).into());
    }
    Ok(Wanted {
        ids,
        max_blob_bytes,
        deadline: Instant::now() + Duration::from_secs(seconds),
    })
}

/// Gives the first part of the answer and the receiver of the others. The first result is
/// ready then, so each error before it still gets its status.
async fn start(
    st: &Arc<AppState>,
    owner: &str,
    name: &str,
    body: Body,
    requested: &mut usize,
) -> Result<(Part, mpsc::Receiver<Item>), CallError> {
    let bytes = axum::body::to_bytes(body, MAX_BODY)
        .await
        .map_err(|_| CallError::TooLarge("the body is larger than 1 MiB"))?;
    let wanted = wanted(&bytes, requested)?;
    let id = RepoId::new(owner, name).map_err(|_| ApiError::NotFound("repository".into()))?;
    if !st.cfg.placement.serves(id.owner(), id.name()) {
        metrics::counter!("walgit_not_served_here_total", "service" => "blobs").increment(1);
        let text = format!("{id} is not served by this host; retry shortly");
        return Err(ApiError::ServiceUnavailable(text).into());
    }
    let deadline = wanted.deadline;
    // The drop of the receiver, also at the time limit, stops the producer.
    let first = timeout_at(deadline, async {
        let handle = st.registry.open(&id).await?;
        let packs = synced_packs(&handle).await?;
        // Before the first result, so that its error gets a status.
        let record = handle.load_absent(&packs.manifest).await?;
        // After the sync, so that a slow download does not take a place.
        let place = READS.try_acquire().map_err(|_| {
            ApiError::ServiceUnavailable("all places for this read are in use; retry".into())
        })?;
        let (tx, mut parts) = mpsc::channel(PARTS_WAITING);
        let local = handle.local().clone();
        let state = st.clone();
        let output = Output {
            tx,
            runtime: Handle::current(),
            until: deadline + SEND_TIME,
        };
        tokio::task::spawn_blocking(move || {
            let SyncedPacks {
                manifest,
                access,
                pin,
                ..
            } = packs;
            let results = {
                // The read can outlive the request, so it owns the pin and the place.
                let _owned = (pin, place);
                let source = match access {
                    ObjectAccess::Local => Source::local(&local, &manifest.packs),
                    ObjectAccess::Remote(packs) => Ok(Source::Remote(packs)),
                };
                source
                    .map_err(|e| Stopped::Failed(git_error("blobs", e)))
                    .and_then(|source| {
                        let producer = Producer {
                            source,
                            hash: local.object_format().kind(),
                            record: record.as_deref(),
                            wanted: &wanted,
                            memory: &state.decode_memory,
                            output: &output,
                        };
                        producer.run()
                    })
            };
            // The place is free before the caller sees the end, so it can repeat at once.
            output.finish(results);
        });
        match parts.recv().await {
            Some(Ok(first)) => Ok((first, parts)),
            Some(Err(e)) => Err(CallError::from(e)),
            None => Err(ApiError::Internal("blobs: the read stopped".into()).into()),
        }
    });
    first.await.unwrap_or_else(|_| Err(ReadError::Time.into()))
}

enum Part {
    /// A result line and its status.
    Line(&'static str, Bytes),
    Data(Bytes),
    /// The end line. An answer without this part is broken.
    End(Bytes),
}

type Item = Result<Part, ReadError>;

/// Why a producer ends before the last result.
enum Stopped {
    /// The client is gone, or it reads too slowly.
    Gone,
    Failed(ReadError),
}

/// The way from the blocking thread to the answer.
struct Output {
    tx: mpsc::Sender<Item>,
    runtime: Handle,
    until: Instant,
}

impl Output {
    fn send(&self, part: Part) -> Result<(), Stopped> {
        // `timeout_at` needs the runtime when it starts, so it is inside the block.
        let sent = async { timeout_at(self.until, self.tx.send(Ok(part))).await };
        match self.runtime.block_on(sent) {
            Ok(Ok(())) => Ok(()),
            _ => Err(Stopped::Gone),
        }
    }

    fn line(&self, line: ResultLine) -> Result<(), Stopped> {
        let status = line.status;
        self.send(Part::Line(status, json_line(&line)?))
    }

    /// Ends the answer. This does not keep the thread: a slow client can delay the last part.
    fn finish(self, results: Result<usize, Stopped>) {
        let end = results.and_then(|results| json_line(&EndLine { end: true, results }));
        let last = match end {
            Ok(line) => Ok(Part::End(line)),
            Err(Stopped::Failed(e)) => Err(e),
            Err(Stopped::Gone) => return,
        };
        let Self { tx, runtime, until } = self;
        runtime.spawn(async move { timeout_at(until, tx.send(last)).await.is_ok() });
    }
}

fn json_line(value: &impl Serialize) -> Result<Bytes, Stopped> {
    let mut line = serde_json::to_vec(value).map_err(|e| {
        let e = ApiError::Internal(format!("blobs: {e}"));
        Stopped::Failed(e.into())
    })?;
    line.push(b'\n');
    Ok(line.into())
}

enum Source<'a> {
    Local {
        /// Proves that an object is absent.
        objects: Box<LocalObjects<'a>>,
        contents: PackContents,
    },
    Remote(Arc<RemotePacks>),
}

impl<'a> Source<'a> {
    fn local(repo: &'a LocalRepo, packs: &'a [PackRef]) -> Result<Self, GitError> {
        Ok(Source::Local {
            objects: Box::new(LocalObjects::new(repo, packs)?),
            contents: PackContents::open(repo)?,
        })
    }
}

/// A present content before its read.
struct Found {
    /// The copy that the read decodes. `None` for the store, which has one copy.
    copy: Option<Copy>,
    cost: u64,
}

/// Reads the contents on a blocking thread. It holds one content at a time.
struct Producer<'a> {
    source: Source<'a>,
    hash: gix_hash::Kind,
    record: Option<&'a AbsentRecord>,
    wanted: &'a Wanted,
    memory: &'a DecodeMemory,
    output: &'a Output,
}

impl Producer<'_> {
    /// Gives the number of results.
    fn run(&self) -> Result<usize, Stopped> {
        let mut sent = 0;
        let mut not_sent = None;
        for (i, id) in self.wanted.ids.iter().enumerate() {
            if not_sent.is_none() {
                not_sent = match self.result(id, &mut sent) {
                    Ok(reason) => reason,
                    // The first result is never `not_sent`, so each answer has progress.
                    Err(Stopped::Failed(ReadError::Time)) if i > 0 => Some("time"),
                    Err(e) => return Err(e),
                };
            }
            if not_sent.is_some() {
                self.output.line(line(id, "not_sent", None, not_sent))?;
            }
        }
        Ok(self.wanted.ids.len())
    }

    /// Sends one result, or gives the reason why it and all later ones are not sent.
    fn result(&self, id: &ObjectId, sent: &mut u64) -> Result<Option<&'static str>, Stopped> {
        if Instant::now() >= self.wanted.deadline {
            return Err(Stopped::Failed(ReadError::Time));
        }
        // The repository cannot have an ID of the other object format.
        let header = if id.kind() == self.hash {
            self.header(id)?
        } else {
            None
        };
        let result = match header {
            None => match self.record.and_then(|r| r.refused.get(id)) {
                Some(r) => line(id, "refused", Some(r.size), Some(r.reason.as_str())),
                None => line(id, "absent", None, None),
            },
            Some((Kind::Blob, size)) if size > self.wanted.max_blob_bytes => {
                line(id, "too_large", Some(size), None)
            }
            Some((Kind::Blob, size)) => {
                let found = self.locate(id)?;
                match self.memory.part(found.cost) {
                    // Before the check of the answer size: a repeat of the request cannot help.
                    None => line(id, "too_costly", Some(size), None),
                    Some(_) if *sent + size > MAX_ANSWER_BYTES => return Ok(Some("bytes")),
                    Some(part) => {
                        *sent += self.content(id, &found, part)?;
                        return Ok(None);
                    }
                }
            }
            Some((Kind::Commit | Kind::Tree | Kind::Tag, _)) => line(id, "not_a_blob", None, None),
        };
        self.output.line(result)?;
        Ok(None)
    }

    /// Kind and size. `None` is the proof that no pack of the manifest has the object.
    fn header(&self, id: &ObjectId) -> Result<Option<(Kind, u64)>, Stopped> {
        match &self.source {
            Source::Local { objects, .. } => {
                let header = objects.try_header(id).map_err(failed)?;
                Ok(header.map(|h| (h.kind, h.size)))
            }
            Source::Remote(packs) => self.wait(packs.header(id)),
        }
    }

    /// Finds the memory that the read of a present content needs.
    fn locate(&self, id: &ObjectId) -> Result<Found, Stopped> {
        let found = match &self.source {
            Source::Local { contents, .. } => {
                let copy = contents.cheapest(id).map_err(git_failed)?;
                copy.map(|copy| Found {
                    cost: copy.cost,
                    copy: Some(copy),
                })
            }
            Source::Remote(packs) => {
                let cost = self.wait(packs.decode_cost(id))?;
                cost.map(|cost| Found { copy: None, cost })
            }
        };
        found.ok_or_else(|| missing(id))
    }

    /// Sends the line and the bytes of a content, and gives its size.
    fn content(&self, id: &ObjectId, found: &Found, part: PartSize) -> Result<u64, Stopped> {
        let data = self.decode(id, found, part)?;
        // The hash proves this size. The size of the header has no proof.
        let size = data.len() as u64;
        self.output.line(line(id, "ok", Some(size), None))?;
        for part in data.chunks(PART_BYTES) {
            // A copy: a slice would keep the complete content in a slow answer.
            self.output.send(Part::Data(Bytes::copy_from_slice(part)))?;
        }
        self.output.send(Part::Data(Bytes::from_static(b"\n")))?;
        Ok(size)
    }

    /// Reads a content and proves its hash. The part of the memory limit goes back at the end,
    /// so a slow client does not keep it.
    fn decode(&self, id: &ObjectId, found: &Found, part: PartSize) -> Result<Bytes, Stopped> {
        let taken = self.wait(async { Ok(self.memory.take(part).await) })?;
        let _taken = taken.map_err(|e| Stopped::Failed(e.into()))?;
        let data = match (&self.source, &found.copy) {
            (Source::Local { contents, .. }, Some(copy)) => {
                let data = contents.read(id, copy).map_err(git_failed)?;
                verify(id, Kind::Blob, &data).map_err(git_failed)?;
                Bytes::from(data)
            }
            (Source::Remote(packs), _) => {
                let object = self.wait(packs.find(id));
                // Also after an error: the steps before it can be in the cache.
                packs.trim_decoded();
                let object = object?.ok_or_else(|| missing(id))?;
                verify(id, Kind::Blob, &object.data).map_err(git_failed)?;
                Bytes::copy_from_slice(&object.data)
            }
            (Source::Local { .. }, None) => return Err(missing(id)),
        };
        Ok(data)
    }

    /// Waits for a read of the store until the time limit, but only while the client waits.
    fn wait<T>(&self, read: impl Future<Output = Result<T, WalError>>) -> Result<T, Stopped> {
        self.output.runtime.block_on(async {
            tokio::select! {
                () = self.output.tx.closed() => Err(Stopped::Gone),
                read = timeout_at(self.wanted.deadline, read) => match read {
                    Ok(read) => read.map_err(|e| Stopped::Failed(e.into())),
                    Err(_) => Err(Stopped::Failed(ReadError::Time)),
                },
            }
        })
    }
}

/// The header had the object, so its absence is an error.
fn missing(id: &ObjectId) -> Stopped {
    git_failed(GitError::MissingObject {
        oid: id.to_string(),
    })
}

fn git_failed(e: GitError) -> Stopped {
    Stopped::Failed(git_error("blobs", e))
}

fn failed(e: gix_object::find::Error) -> Stopped {
    git_failed(GitError::Gix(e))
}

fn line(
    id: &ObjectId,
    status: &'static str,
    size: Option<u64>,
    reason: Option<&'static str>,
) -> ResultLine {
    ResultLine {
        id: id.to_string(),
        status,
        size,
        reason,
    }
}

/// The body of an answer. A producer that stops without the end line gives an error, which
/// breaks the connection. A normal end would look like a complete answer.
struct Answer {
    first: Option<Part>,
    parts: mpsc::Receiver<Item>,
    ended: bool,
    log: AnswerLog,
}

impl Stream for Answer {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.ended {
            return Poll::Ready(None);
        }
        let next = match self.first.take() {
            Some(first) => Some(Ok(first)),
            None => ready!(self.parts.poll_recv(cx)),
        };
        let bytes = match next {
            Some(Ok(Part::Line(status, bytes))) => {
                *self.log.results.entry(status).or_default() += 1;
                bytes
            }
            Some(Ok(Part::Data(bytes))) => bytes,
            Some(Ok(Part::End(bytes))) => {
                self.ended = true;
                self.log.complete = true;
                bytes
            }
            broken => {
                self.ended = true;
                let error = match broken {
                    Some(Err(e)) => api_error(e).message(),
                    _ => "the read stopped, or the client was too slow".into(),
                };
                tracing::warn!(repo = self.log.repo, error, "many blobs: broken answer");
                let error = std::io::Error::other("the answer is not complete");
                return Poll::Ready(Some(Err(error)));
            }
        };
        self.log.bytes += bytes.len();
        Poll::Ready(Some(Ok(bytes)))
    }
}

/// Writes one line at the end of an answer, also for a client that closed its connection.
struct AnswerLog {
    repo: String,
    requested: usize,
    started: Instant,
    results: HashMap<&'static str, usize>,
    bytes: usize,
    complete: bool,
}

impl Drop for AnswerLog {
    fn drop(&mut self) {
        let count = |status| self.results.get(status).copied().unwrap_or(0);
        tracing::info!(
            repo = self.repo,
            ids = self.requested,
            status = 200,
            results = self.results.values().sum::<usize>(),
            ok = count("ok"),
            absent = count("absent"),
            refused = count("refused"),
            too_large = count("too_large"),
            too_costly = count("too_costly"),
            not_a_blob = count("not_a_blob"),
            not_sent = count("not_sent"),
            bytes = self.bytes,
            complete = self.complete,
            elapsed_ms = millis(self.started),
            "many blobs"
        );
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;
    use walgit_git::ObjectFormat;

    use super::*;

    fn answer(items: Vec<Item>) -> Answer {
        let (tx, parts) = mpsc::channel(PARTS_WAITING);
        for item in items {
            assert!(tx.try_send(item).is_ok());
        }
        Answer {
            first: Some(Part::Line("absent", Bytes::from_static(b"first"))),
            parts,
            ended: false,
            log: AnswerLog {
                repo: "o/r".into(),
                requested: 1,
                started: Instant::now(),
                results: HashMap::new(),
                bytes: 0,
                complete: false,
            },
        }
    }

    #[tokio::test]
    async fn only_the_end_line_ends_an_answer() {
        let mut complete = answer(vec![Ok(Part::End(Bytes::from_static(b"end")))]);
        assert_eq!(complete.next().await.unwrap().unwrap(), "first");
        assert_eq!(complete.next().await.unwrap().unwrap(), "end");
        assert!(complete.next().await.is_none());
        assert!(complete.log.complete);

        for items in [vec![], vec![Err(ReadError::Time)]] {
            let mut broken = answer(items);
            assert_eq!(broken.next().await.unwrap().unwrap(), "first");
            assert!(broken.next().await.unwrap().is_err());
            assert!(broken.next().await.is_none());
            assert!(!broken.log.complete);
        }
    }

    #[tokio::test]
    async fn the_time_limit_and_a_damaged_object_have_their_status() {
        let late = CallError::from(ReadError::Time).into_response();
        assert_eq!(late.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(late.headers()[header::RETRY_AFTER], "15");
        let missing = GitError::MissingObject { oid: "1".into() };
        for e in [missing, GitError::InvalidInput("damaged".into())] {
            let e = CallError::from(git_error("blobs", e)).into_response();
            assert_eq!(e.status(), StatusCode::INTERNAL_SERVER_ERROR);
        }
    }

    /// The producer finds the end of the time itself, also without a wait for the store.
    #[test]
    fn the_time_limit_before_the_first_result_is_an_error() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let id = RepoId::new("o", "r").unwrap();
        let repo = LocalRepo::init(dir.path(), &id, ObjectFormat::Sha1).unwrap();
        let now = Instant::now();
        let (tx, mut parts) = mpsc::channel(PARTS_WAITING);
        let output = Output {
            tx,
            runtime: runtime.handle().clone(),
            until: now + SEND_TIME,
        };
        for (deadline, late) in [(now, true), (now + SEND_TIME, false)] {
            let wanted = Wanted {
                ids: vec![ObjectId::null(gix_hash::Kind::Sha1)],
                max_blob_bytes: MAX_BLOB_BYTES,
                deadline,
            };
            let memory = DecodeMemory::new(0);
            let producer = Producer {
                source: Source::local(&repo, &[]).unwrap(),
                hash: gix_hash::Kind::Sha1,
                record: None,
                wanted: &wanted,
                memory: &memory,
                output: &output,
            };
            let result = producer.run();
            let stopped = matches!(result, Err(Stopped::Failed(ReadError::Time)));
            assert_eq!(stopped, late);
            assert_eq!(parts.try_recv().is_err(), late);
        }
    }

    #[test]
    fn the_number_of_ids_is_known_after_an_error() {
        let unknown = "1".repeat(40);
        for (blobs, status) in [(vec![unknown; 1001], 413), (vec!["x".into(); 2], 400)] {
            let body = serde_json::json!({ "blobs": blobs }).to_string();
            let mut requested = 0;
            let error = wanted(body.as_bytes(), &mut requested).err().unwrap();
            assert_eq!(error.into_response().status(), status);
            assert_eq!(requested, blobs.len());
        }
    }

    /// The part of the memory limit is a condition for the read, but not for the send.
    #[test]
    fn a_read_waits_for_memory_and_gives_it_back_before_the_send() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let id = RepoId::new("o", "r").unwrap();
        let repo = LocalRepo::init(dir.path(), &id, ObjectFormat::Sha1).unwrap();
        let content = vec![7; 8 * PART_BYTES];
        let blob = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Blob, &content).unwrap();
        repo.write_loose_object(Kind::Blob, &blob, &content)
            .unwrap();
        // Sufficient for one read of this content, but not for two.
        let limit = 3 * content.len() as u64;
        let memory = DecodeMemory::new(limit);
        let read = |ids: Vec<ObjectId>, time: Duration, look: &mut dyn FnMut(&Part)| {
            let (tx, mut parts) = mpsc::channel(1);
            let now = Instant::now();
            let output = Output {
                tx,
                runtime: runtime.handle().clone(),
                until: now + SEND_TIME,
            };
            let wanted = Wanted {
                ids,
                max_blob_bytes: MAX_BLOB_BYTES,
                deadline: now + time,
            };
            std::thread::scope(|scope| {
                let (repo, memory) = (&repo, &memory);
                let result = scope.spawn(move || {
                    let producer = Producer {
                        source: Source::local(repo, &[]).unwrap(),
                        hash: gix_hash::Kind::Sha1,
                        record: None,
                        wanted: &wanted,
                        memory,
                        output: &output,
                    };
                    let result = producer.run();
                    drop(output);
                    result
                });
                while let Some(part) = parts.blocking_recv() {
                    look(&part.ok().unwrap());
                }
                result.join().unwrap()
            })
        };
        let take_all = || {
            let all = memory.take_within(limit, Duration::from_secs(5));
            runtime.block_on(all).ok()
        };

        // The channel is full after the first two parts, so the producer waits for this client.
        // A panic of the client would thus have no end, so it only records what it finds.
        let mut free = Vec::new();
        let mut look = |part: &Part| {
            if matches!(part, Part::Line("ok", _)) {
                free.push(take_all().is_some());
            }
        };
        let result = read(vec![blob], Duration::from_mins(1), &mut look);
        assert!(matches!(result, Ok(1)));
        assert_eq!(free, [true]);

        let taken = take_all().unwrap();
        let short = Duration::from_millis(300);
        let mut results = 0;
        let result = read(vec![blob], short, &mut |_| results += 1);
        assert_eq!(results, 0, "a result without memory");
        assert!(matches!(result, Err(Stopped::Failed(ReadError::Time))));
        // After a first result, the time limit ends no answer.
        let unknown = ObjectId::from_hex("1".repeat(40).as_bytes()).unwrap();
        let mut statuses = Vec::new();
        let mut look = |part: &Part| {
            if let Part::Line(status, line) = part {
                statuses.push((*status, String::from_utf8_lossy(line).contains("\"time\"")));
            }
        };
        let result = read(vec![unknown, blob], short, &mut look);
        assert!(matches!(result, Ok(2)));
        assert_eq!(statuses, [("absent", false), ("not_sent", true)]);

        // A read that waits continues when the memory is free.
        let wait = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            drop(taken);
        });
        let result = read(vec![blob], Duration::from_mins(1), &mut |_| {});
        assert!(matches!(result, Ok(1)));
        wait.join().unwrap();
    }

    #[test]
    fn a_slow_client_stops_the_producer() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let (tx, mut parts) = mpsc::channel(1);
        let output = Output {
            tx,
            runtime: runtime.handle().clone(),
            until: runtime.block_on(async { Instant::now() }),
        };
        let part = || Part::Data(Bytes::new());
        assert!(output.send(part()).is_ok());
        // The channel is full, and the time for the send is over.
        assert!(matches!(output.send(part()), Err(Stopped::Gone)));
        output.finish(Ok(1));
        std::thread::sleep(Duration::from_millis(50));
        let next = |parts: &mut mpsc::Receiver<Item>| {
            let next = async { tokio::time::timeout(Duration::from_secs(5), parts.recv()).await };
            runtime.block_on(next).unwrap()
        };
        assert!(matches!(next(&mut parts), Some(Ok(Part::Data(_)))));
        assert!(next(&mut parts).is_none());
    }
}
