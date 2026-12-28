//! S3-compatible backend (rustfs for local dev / CI).
//!
//! Uses `aws-sdk-s3` for all operations. GET responses are streamed via
//! presigned URLs + `reqwest` because the SDK's `GetObjectOutput::body()`
//! returns `&ByteStream` with no owned-body extractor. All other operations
//! (PUT, HEAD, DELETE, LIST) use the SDK directly.
//!
//! ## Version tokens
//!
//! S3 `ETags` are used as opaque `Version` strings. Quotes are stripped
//! consistently on read and never stored. For non-multipart uploads the
//! `ETag` is the MD5 of the content; for multipart uploads it is a compound
//! hash. Callers never parse the token — equality comparison suffices.
//!
//! ## Conditional PUT
//!
//! `PutMode::Create`    → `If-None-Match: *`  (object must not exist).
//! `PutMode::Update(v)` → `If-Match: <etag>`  (CAS on current `ETag`).
//! On failure the SDK returns a `PreconditionFailed` service error; we fill
//! `current` via a follow-up HEAD when the SDK doesn't include it.
//!
//! ## Conditional DELETE
//!
//! S3 has no native conditional delete. We emulate via HEAD (read `ETag`) +
//! compare + DELETE, documenting the inherent check-then-act race: a
//! concurrent writer could replace the object between HEAD and DELETE.
//! Acceptable for walgit's lease-guarded semantics.
//! A DELETE without an answer is not repeated: the first one could still run
//! after another writer creates the object again.
//!
//! ## Multipart upload
//!
//! Objects above `cfg.multipart_threshold` use `CreateMultipartUpload` +
//! `UploadPart` + `CompleteMultipartUpload`. `CreateMultipartUpload` does NOT
//! support `If-None-Match`/`If-Match` in the S3 API, so multipart is only
//! used for `PutMode::Overwrite`. For walgit's immutable pack objects
//! (`PutMode::Create`) we use single-shot PUT when the object is large,
//! accepting the (tiny) risk of concurrent create races. CAS-rewritten
//! objects (manifests, leases, bundle lists) are always small → single-shot
//! PUT with conditional headers.
//!
//! ## rustfs compatibility (tested with rustfs/rustfs:latest)
//!
//! See the compatibility notes at the bottom of this file.

use std::ops::Range;
use std::time::Duration;

use aws_sdk_s3::Client as S3Client;
use aws_sdk_s3::config::{Credentials, StalledStreamProtectionConfig};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream as S3ByteStream;
use bytes::Bytes;
use futures::StreamExt;

use crate::{
    BoxStream, GetOptions, GetResult, ObjectMeta, ObjectStore, PutBody, PutMode, PutOptions,
    Result, StoreError, Version, util,
};

mod silence;
use silence::Limits;

/// Attempts for each write. Most callers do not repeat a failed write, so one 503
/// must not end a push. A repeat can turn a landed conditional write into a 412;
/// the manifest CAS and the leases read back what is stored to resolve it. A
/// delete repeats only after an answer of the service.
const WRITE_ATTEMPTS: u32 = 3;

/// S3-compatible object store.
pub struct S3Store {
    /// Writes, with [`WRITE_ATTEMPTS`]. `store.max_retries` does not apply.
    client: S3Client,
    /// Idempotent metadata reads use the configured retry budget.
    read_client: S3Client,
    bucket: String,
    /// reqwest client for streaming GETs via presigned URLs.
    http: reqwest::Client,
    multipart_threshold: u64,
    multipart_part_size: u64,
    max_retries: u32,
    limits: Limits,
}

/// The client for writes and the client for metadata reads.
fn clients(
    cfg: &walgit_config::S3Config,
    creds: &aws_sdk_s3::config::Credentials,
    max_retries: u32,
    limits: Limits,
) -> (S3Client, S3Client) {
    let config = |retry_config| {
        let mut config = aws_sdk_s3::Config::builder()
            .region(aws_sdk_s3::config::Region::new(cfg.region.clone()))
            .credentials_provider(creds.clone())
            .force_path_style(cfg.force_path_style)
            .retry_config(retry_config)
            .http_client(silence::client(limits))
            // Its check needs 1 byte/s and does not see the wait for an answer.
            .stalled_stream_protection(StalledStreamProtectionConfig::disabled())
            .behavior_version_latest();
        if !cfg.endpoint.is_empty() {
            config = config.endpoint_url(&cfg.endpoint);
        }
        config
    };
    let retries = aws_sdk_s3::config::retry::RetryConfig::standard;
    // The SDK limits the retries of all clients of one partition with one quota. Failed
    // reads must not use the quota of the writes: a push would then end at its first 503.
    let read_partition = aws_sdk_s3::config::retry::RetryPartition::new("walgit-read");
    let writes = config(retries().with_max_attempts(WRITE_ATTEMPTS));
    let reads = config(
        retries()
            .with_max_attempts(max_retries.saturating_add(1))
            .with_initial_backoff(std::time::Duration::from_millis(100))
            .with_max_backoff(std::time::Duration::from_secs(2)),
    )
    .retry_partition(read_partition);
    (
        S3Client::from_conf(writes.build()),
        S3Client::from_conf(reads.build()),
    )
}

impl S3Store {
    /// Build a store from `walgit-config::StoreConfig`.
    ///
    /// Credentials are read from the env vars named in
    /// `cfg.s3.access_key_env` / `cfg.s3.secret_key_env`
    /// (defaults `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`), plus
    /// `AWS_SESSION_TOKEN` when present.
    pub fn new(cfg: &walgit_config::StoreConfig) -> anyhow::Result<Self> {
        let access_key = std::env::var(&cfg.s3.access_key_env).map_err(|_| {
            anyhow::anyhow!("s3: env var {} not set (access key)", cfg.s3.access_key_env)
        })?;
        let secret_key = std::env::var(&cfg.s3.secret_key_env).map_err(|_| {
            anyhow::anyhow!("s3: env var {} not set (secret key)", cfg.s3.secret_key_env)
        })?;

        let creds = static_credentials(
            &access_key,
            &secret_key,
            std::env::var("AWS_SESSION_TOKEN").ok(),
        );
        let (client, read_client) = clients(&cfg.s3, &creds, cfg.max_retries, silence::LIMITS);
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()?;

        Ok(S3Store {
            client,
            read_client,
            bucket: cfg.bucket.clone(),
            http,
            multipart_threshold: cfg.multipart_threshold.as_u64(),
            multipart_part_size: cfg.multipart_part_size.as_u64(),
            max_retries: cfg.max_retries,
            limits: silence::LIMITS,
        })
    }

    /// `bytes=start-(end-1)` for a half-open range (S3 Range is inclusive).
    fn range_header(range: &Range<u64>) -> String {
        format!("bytes={}-{}", range.start, range.end.saturating_sub(1))
    }

    // ---- GET via presigned URL + reqwest (true streaming) ---------------

    async fn presigned_get(&self, key: &str, opts: &GetOptions) -> Result<reqwest::Response> {
        let mut builder = self.client.get_object().bucket(&self.bucket).key(key);

        if let Some(v) = &opts.if_none_match {
            builder = builder.if_none_match(v.as_str());
        }
        if let Some(v) = &opts.if_match {
            builder = builder.if_match(v.as_str());
        }
        if let Some(r) = &opts.range {
            builder = builder.range(Self::range_header(r));
        }

        let mut attempt = 0u32;
        loop {
            // Sign each attempt: the attempts together can take longer than one URL is valid.
            let presigning = PresigningConfig::expires_in(Duration::from_mins(1))
                .map_err(|e| StoreError::other(anyhow::anyhow!("presigning config: {e}")))?;
            let presigned = builder
                .clone()
                .presigned(presigning)
                .await
                .map_err(|e| StoreError::other(anyhow::anyhow!("presigning get: {e}")))?;

            let mut req = self.http.get(presigned.uri());
            for (name, value) in presigned.headers() {
                req = req.header(name, value);
            }
            let sent = tokio::time::timeout(self.limits.silence, req.send()).await;
            let error = match sent {
                Ok(Ok(response))
                    if matches!(response.status().as_u16(), 429 | 500..=599)
                        && attempt < self.max_retries =>
                {
                    format!("status {}", response.status())
                }
                Ok(Ok(response)) => return Ok(response),
                // The text of the error has the signed URL, which gives access to the object.
                Ok(Err(error)) => error.without_url().to_string(),
                Err(_) => format!("no answer for {:?}", self.limits.silence),
            };
            if attempt >= self.max_retries {
                return Err(StoreError::retryable(anyhow::anyhow!(
                    "s3 get http: {error}"
                )));
            }
            tracing::warn!(key, attempt, %error, "retrying failed s3 get");
            let delay = util::backoff(
                attempt,
                std::time::Duration::from_millis(100),
                std::time::Duration::from_secs(2),
            );
            attempt += 1;
            tokio::time::sleep(delay).await;
        }
    }

    fn get_result_from_response(
        key: &str,
        resp: reqwest::Response,
        limit: Duration,
    ) -> Result<GetResult> {
        let status = resp.status();
        let etag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_owned());
        let content_length = resp
            .headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<u64>().ok());

        // `ObjectMeta::size` is the size of the whole object (as on GCS/memory),
        // also for range reads: `Content-Range: bytes a-b/total` carries it.
        let total = resp
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.rsplit_once('/'))
            .and_then(|(_, t)| t.trim().parse::<u64>().ok());

        match status.as_u16() {
            200 | 206 => {
                let version = Version::new(etag.as_deref().unwrap_or(""));
                let meta = ObjectMeta {
                    key: key.into(),
                    size: total.or(content_length).unwrap_or(0),
                    version,
                };
                let body = limited_body(resp.bytes_stream(), limit);
                Ok(GetResult::Object { meta, body })
            }
            304 => Ok(GetResult::NotModified {
                version: Version::new(etag.as_deref().unwrap_or("")),
            }),
            404 => Err(StoreError::NotFound { key: key.into() }),
            412 => Err(StoreError::PreconditionFailed {
                key: key.into(),
                current: etag.map(Version::new),
            }),
            s if s >= 500 || s == 429 => {
                Err(StoreError::Retryable(anyhow::anyhow!("s3 get status {s}")))
            }
            s => Err(StoreError::Other(anyhow::anyhow!("s3 get status {s}"))),
        }
    }
}

/// Ends the body with an error when no piece arrives for `limit`. The time
/// counts only while the caller waits for a piece.
fn limited_body(
    body: impl futures::Stream<Item = reqwest::Result<Bytes>> + Send + 'static,
    limit: Duration,
) -> crate::ByteStream {
    futures::stream::unfold(Some(body.boxed()), move |body| async move {
        let mut body = body?;
        let error = match tokio::time::timeout(limit, body.next()).await {
            Ok(Some(Ok(piece))) => return Some((Ok(piece), Some(body))),
            Ok(Some(Err(error))) => anyhow::anyhow!("s3 body: {error}"),
            Ok(None) => return None,
            Err(_) => anyhow::anyhow!("s3 body: no data for {limit:?}"),
        };
        Some((Err(StoreError::retryable(error)), None))
    })
    .boxed()
}

// ---- PutBody → SDK ByteStream ------------------------------------------

async fn body_to_s3(body: PutBody) -> Result<(S3ByteStream, u64)> {
    Ok(match body {
        PutBody::Bytes(b) => {
            let len = b.len() as u64;
            (S3ByteStream::from(b), len)
        }
        PutBody::Stream { len, stream } => {
            // Collect into Bytes: walgit's Stream bodies are small objects
            // (manifests, leases). Large packs use PutBody::File which
            // streams via ByteStream::read_from().
            let collected =
                util::collect(stream, usize::try_from(len).map_err(StoreError::other)?).await?;
            (S3ByteStream::from(collected), len)
        }
        PutBody::File(path) => {
            let meta = tokio::fs::metadata(&path)
                .await
                .map_err(|e| StoreError::other(anyhow::anyhow!("stat {}: {e}", path.display())))?;
            let len = meta.len();
            let stream = S3ByteStream::read_from()
                .path(&path)
                .buffer_size(64 * 1024)
                .build()
                .await
                .map_err(|e| StoreError::other(anyhow::anyhow!("file stream: {e}")))?;
            (stream, len)
        }
    })
}

// ---- error classification ----------------------------------------------

/// Extract the error code string from an `SdkError`'s service error metadata.
fn err_code<E>(err: &aws_sdk_s3::error::SdkError<E>) -> Option<&str>
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    err.as_service_error().and_then(|e| e.meta().code())
}

/// S3 error codes that mean "the service could not serve this request now",
/// as opposed to "this request is wrong". The GCS counterpart is
/// `gcs::is_retryable`'s status set.
fn is_transient_code(code: &str) -> bool {
    matches!(
        code,
        // Throttling: the request rate exceeded what the prefix will take.
        "SlowDown" | "RequestLimitExceeded" | "ThrottlingException" | "TooManyRequests"
        // The service's own faults.
        | "InternalError" | "ServiceUnavailable"
        // The socket went idle mid-PUT; S3 reports this as 400 RequestTimeout.
        | "RequestTimeout"
    )
}

/// HTTP statuses that mean the same, for services whose error codes we do not
/// recognise (rustfs and other S3-compatible stores do not all use AWS codes).
fn is_transient_status(status: u16) -> bool {
    matches!(status, 429 | 500 | 502 | 503 | 504)
}

/// Whether an SDK failure is worth another attempt at walgit's layer.
///
/// The SDK retries transient failures itself (standard mode: [`WRITE_ATTEMPTS`]
/// for a write, `store.max_retries` + 1 attempts for a HEAD or a LIST) and
/// surfaces what it could not absorb — but those leftovers are still
/// transient, and walgit has its own, longer-horizon retry above them:
/// `coord::cas_update` backs off and re-reads the manifest on `Retryable`, and
/// `smart::wal_err` turns it into a 503 the git client can retry rather than a
/// 500 it cannot. Everything here used to collapse into `Other`, so a
/// throttled manifest CAS failed the push outright on S3 while the same
/// throttle on GCS was absorbed.
fn is_retryable<E>(err: &aws_sdk_s3::error::SdkError<E>) -> bool
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    // No complete response: a time limit, a lost connection or a body that stops.
    if matches!(
        err,
        aws_sdk_s3::error::SdkError::TimeoutError(_)
            | aws_sdk_s3::error::SdkError::DispatchFailure(_)
            | aws_sdk_s3::error::SdkError::ResponseError(_)
    ) {
        return true;
    }
    err_code(err).is_some_and(is_transient_code)
        || err
            .raw_response()
            .is_some_and(|r| is_transient_status(r.status().as_u16()))
}

/// Wrap an SDK failure, keeping the retryable/permanent distinction that
/// `StoreError::is_retryable` is read for.
fn classify_error<E>(context: &str, err: &aws_sdk_s3::error::SdkError<E>) -> StoreError
where
    E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    if is_retryable(err) {
        StoreError::Retryable(anyhow::anyhow!("{context}: {err}"))
    } else {
        StoreError::Other(anyhow::anyhow!("{context}: {err}"))
    }
}

fn classify_put_error(
    key: &str,
    err: &aws_sdk_s3::error::SdkError<aws_sdk_s3::operation::put_object::PutObjectError>,
) -> StoreError {
    let code = err_code(err).unwrap_or("");
    match code {
        "PreconditionFailed" => StoreError::PreconditionFailed {
            key: key.into(),
            current: None,
        },
        // The SDK may have sent this request before and lost the reply: the write in progress can
        // be our own.
        "ConditionalRequestConflict" => StoreError::Conflict { key: key.into() },
        _ => classify_error("s3 put error", err),
    }
}

fn classify_list_error(
    err: &aws_sdk_s3::error::SdkError<aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error>,
) -> StoreError {
    classify_error("s3 list error", err)
}

#[async_trait::async_trait]
impl ObjectStore for S3Store {
    fn backend(&self) -> &'static str {
        "s3"
    }

    async fn get(&self, key: &str, opts: GetOptions) -> Result<GetResult> {
        let resp = self.presigned_get(key, &opts).await?;
        Self::get_result_from_response(key, resp, self.limits.silence)
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>> {
        let resp = self
            .read_client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await;

        match resp {
            Ok(out) => {
                let etag = out.e_tag().map(|s| s.trim_matches('"').to_owned());
                let size =
                    u64::try_from(out.content_length().unwrap_or(0)).map_err(StoreError::other)?;
                Ok(Some(ObjectMeta {
                    key: key.into(),
                    size,
                    version: Version::new(etag.as_deref().unwrap_or("")),
                }))
            }
            Err(err) => {
                if let Some(aws_sdk_s3::operation::head_object::HeadObjectError::NotFound(_)) =
                    err.as_service_error()
                {
                    return Ok(None);
                }
                Err(classify_error("s3 head error", &err))
            }
        }
    }

    async fn put(&self, key: &str, body: PutBody, opts: PutOptions) -> Result<ObjectMeta> {
        let (s3_body, len) = body_to_s3(body).await?;

        // Multipart only for Overwrite (CreateMultipartUpload has no
        // conditional header support in the S3 API). Create/Update always
        // use single-shot PUT.
        let use_multipart =
            len > self.multipart_threshold && matches!(opts.mode, PutMode::Overwrite);

        if use_multipart {
            return self.multipart_put(key, s3_body, len, &opts).await;
        }

        let mut builder = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(s3_body)
            .content_length(i64::try_from(len).map_err(StoreError::other)?);

        match &opts.mode {
            PutMode::Overwrite => {}
            PutMode::Create => {
                builder = builder.if_none_match("*");
            }
            PutMode::Update(v) => {
                builder = builder.if_match(v.as_str());
            }
        }

        if let Some(ct) = opts.content_type {
            builder = builder.content_type(ct);
        }

        let result = builder.send().await;
        match result {
            Ok(resp) => {
                let etag = resp.e_tag().map(|s| s.trim_matches('"').to_owned());
                Ok(ObjectMeta {
                    key: key.into(),
                    size: len,
                    version: Version::new(etag.as_deref().unwrap_or("")),
                })
            }
            Err(e) => {
                let mut err = classify_put_error(key, &e);
                // Fill `current` via HEAD if we got a PreconditionFailed.
                if let StoreError::PreconditionFailed { current: c, .. } = &mut err
                    && c.is_none()
                {
                    *c = self.head(key).await.ok().flatten().map(|m| m.version);
                }
                Err(err)
            }
        }
    }

    async fn delete(&self, key: &str, if_version: Option<Version>) -> Result<()> {
        if let Some(want) = &if_version {
            // S3 has no conditional delete: emulate via HEAD + compare + DELETE.
            // RACE: a concurrent writer could replace the object between HEAD
            // and DELETE. Acceptable for walgit's lease-guarded semantics.
            let head = self.head(key).await?;
            match head {
                None => return Err(StoreError::NotFound { key: key.into() }),
                Some(meta) if &meta.version != want => {
                    return Err(StoreError::PreconditionFailed {
                        key: key.into(),
                        current: Some(meta.version),
                    });
                }
                _ => {}
            }
        }

        // A repeat after a lost answer is not safe: the first request can still run, and then
        // remove an object that another writer creates after the second one.
        let once = aws_sdk_s3::config::Builder::new()
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled());
        let mut attempt = 0;
        let resp = loop {
            let resp = self
                .client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .customize()
                .config_override(once.clone())
                .send()
                .await;
            attempt += 1;
            match &resp {
                Err(err @ aws_sdk_s3::error::SdkError::ServiceError(_))
                    if attempt < WRITE_ATTEMPTS && is_retryable(err) => {}
                _ => break resp,
            }
            let delay = util::backoff(attempt - 1, Duration::from_secs(1), Duration::from_secs(20));
            tokio::time::sleep(delay).await;
        };

        match resp {
            Ok(_) => Ok(()),
            Err(err) => {
                // S3 DeleteObject is idempotent: deleting a non-existent key
                // returns Ok, not an error. If we get here, it's a real error.
                // For unconditional deletes we treat any error as transient.
                if if_version.is_none() {
                    // Unconditional delete — be lenient (idempotent on S3/rustfs).
                    let err_str = err.to_string();
                    if err_str.contains("404")
                        || err_str.contains("NoSuchKey")
                        || err_str.contains("not found")
                    {
                        return Ok(());
                    }
                }
                Err(classify_error("s3 delete error", &err))
            }
        }
    }

    fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let client = self.read_client.clone();
        let bucket = self.bucket.clone();
        let prefix = prefix.to_owned();
        let start_after = start_after.map(std::borrow::ToOwned::to_owned);

        Box::pin(futures::stream::unfold(
            ListState {
                client,
                bucket,
                prefix,
                start_after,
                continuation_token: None,
                started: false,
                buffer: Vec::new().into_iter(),
            },
            |mut state| async move {
                // Drain buffered items first.
                if let Some(item) = state.buffer.next() {
                    return Some((item, state));
                }

                if state.started && state.continuation_token.is_none() {
                    return None;
                }
                state.started = true;

                let mut builder = state
                    .client
                    .list_objects_v2()
                    .bucket(&state.bucket)
                    .prefix(&state.prefix)
                    .max_keys(1000);

                if let Some(sa) = &state.start_after {
                    builder = builder.start_after(sa);
                }
                if let Some(ct) = &state.continuation_token {
                    builder = builder.continuation_token(ct);
                }

                match builder.send().await {
                    Ok(resp) => {
                        let items: Vec<Result<ObjectMeta>> = resp
                            .contents()
                            .iter()
                            .map(|obj| {
                                let etag = obj.e_tag().map(|s| s.trim_matches('"').to_owned());
                                Ok(ObjectMeta {
                                    key: obj.key().unwrap_or("").to_owned(),
                                    size: u64::try_from(obj.size().unwrap_or(0))
                                        .map_err(StoreError::other)?,
                                    version: Version::new(etag.as_deref().unwrap_or("")),
                                })
                            })
                            .collect();

                        state.continuation_token = resp
                            .is_truncated()
                            .unwrap_or(false)
                            .then(|| {
                                resp.next_continuation_token()
                                    .map(std::borrow::ToOwned::to_owned)
                            })
                            .flatten();
                        state.buffer = items.into_iter();

                        let item = state.buffer.next();
                        item.map(|i| (i, state))
                    }
                    Err(err) => Some((Err(classify_list_error(&err)), state)),
                }
            },
        ))
    }

    async fn list_prefixes(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut continuation_token: Option<String> = None;
        loop {
            let mut builder = self
                .read_client
                .list_objects_v2()
                .bucket(&self.bucket)
                .prefix(prefix)
                .delimiter("/")
                .max_keys(1000);
            if let Some(ct) = &continuation_token {
                builder = builder.continuation_token(ct);
            }
            let resp = builder.send().await.map_err(|e| classify_list_error(&e))?;
            out.extend(
                resp.common_prefixes()
                    .iter()
                    .filter_map(|p| p.prefix().map(str::to_owned)),
            );
            continuation_token = resp
                .is_truncated()
                .unwrap_or(false)
                .then(|| {
                    resp.next_continuation_token()
                        .map(std::borrow::ToOwned::to_owned)
                })
                .flatten();
            if continuation_token.is_none() {
                break;
            }
        }
        out.sort();
        out.dedup();
        Ok(out)
    }

    /// A presigned GET (1 h): the edge needs no credentials and `Range` stays free (unsigned).
    async fn accel_target(&self, key: &str) -> Option<crate::AccelTarget> {
        let url = self
            .signed_get_url(key, Duration::from_hours(1))
            .await
            .ok()
            .flatten()?;
        Some(crate::AccelTarget {
            url,
            authorization: None,
        })
    }

    fn supports_compose(&self) -> bool {
        true
    }

    /// Concatenate `sources` into `dest` with one multipart upload whose parts are
    /// `UploadPartCopy` byte ranges of the sources — nothing streams through this process
    /// except the parts S3 will not copy: every part but the last must be >= 5 MiB, so a
    /// small source (a bundle header in front of a 30 GB pack) is fetched and uploaded
    /// together with the beginning of the next source as one ordinary part.
    async fn compose(
        &self,
        dest: &str,
        sources: &[String],
        opts: PutOptions,
    ) -> Result<ObjectMeta> {
        const MIN_PART: u64 = 5 * 1024 * 1024;
        const COPY_PART: u64 = 1024 * 1024 * 1024; // <= 5 GiB per UploadPartCopy
        if sources.is_empty() {
            return Err(StoreError::InvalidArgument(
                "compose needs at least one source".into(),
            ));
        }
        if let PutMode::Create = opts.mode
            && self.head(dest).await?.is_some()
        {
            return Err(StoreError::PreconditionFailed {
                key: dest.to_owned(),
                current: None,
            });
        }
        // Sizes first: the layout of parts depends on them.
        let mut sizes = Vec::with_capacity(sources.len());
        for src in sources {
            let m = self
                .head(src)
                .await?
                .ok_or_else(|| StoreError::NotFound { key: src.clone() })?;
            sizes.push(m.size);
        }
        let mut total = 0u64;
        let mut layout = Vec::with_capacity(sources.len());
        for (source, size) in sources.iter().zip(&sizes) {
            let end = total
                .checked_add(*size)
                .ok_or_else(|| StoreError::other(anyhow::anyhow!("compose size overflow")))?;
            layout.push((total, end, source));
            total = end;
        }
        // The virtual concatenation, cut into parts: a part is [start, end) of the whole.
        // Runs that lie inside one source and are >= MIN_PART become copies; everything else
        // (a small source, the tail that pads it to MIN_PART) is read and uploaded.
        let mut create = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(dest);
        if let Some(ct) = opts.content_type {
            create = create.content_type(ct);
        }
        if opts.immutable {
            create = create.cache_control("public, max-age=31536000, immutable");
        }
        let upload = create
            .send()
            .await
            .map_err(|e| classify_error("s3 create multipart", &e))?;
        let upload_id = upload
            .upload_id()
            .ok_or_else(|| {
                StoreError::other(anyhow::anyhow!("no upload_id from CreateMultipartUpload"))
            })?
            .to_owned();
        let mut parts: Vec<aws_sdk_s3::types::CompletedPart> = Vec::new();
        let mut part_number = 1i32;
        let mut pos: u64 = 0; // absolute offset into the concatenation
        let source_at = |position| {
            layout
                .iter()
                .find(|(_, end, _)| position < *end)
                .ok_or_else(|| {
                    StoreError::other(anyhow::anyhow!("compose source offset out of bounds"))
                })
        };
        let result: Result<()> = async {
            while pos < total {
                // Which source does `pos` fall in, and how far does it run?
                let &(src_start, src_end, source) = source_at(pos)?;
                let run = src_end - pos;
                let last_part = src_end == total;
                if run >= MIN_PART || last_part {
                    // Copy a range of this one source.
                    let len = run.min(COPY_PART);
                    let from = pos - src_start;
                    let part = self
                        .client
                        .upload_part_copy()
                        .bucket(&self.bucket)
                        .key(dest)
                        .upload_id(&upload_id)
                        .part_number(part_number)
                        .copy_source(format!(
                            "{}/{}",
                            self.bucket,
                            crate::util::encode_path(source)
                        ))
                        .copy_source_range(format!("bytes={from}-{}", from + len - 1))
                        .send()
                        .await
                        .map_err(|e| classify_error("s3 upload part copy", &e))?;
                    let etag = part
                        .copy_part_result()
                        .and_then(|r| r.e_tag())
                        .unwrap_or("")
                        .to_owned();
                    parts.push(
                        aws_sdk_s3::types::CompletedPart::builder()
                            .e_tag(etag)
                            .part_number(part_number)
                            .build(),
                    );
                    pos += len;
                } else {
                    // Too small to copy on its own: read MIN_PART bytes across source boundaries.
                    let want = MIN_PART.min(total - pos);
                    let mut buf =
                        Vec::with_capacity(usize::try_from(want).map_err(StoreError::other)?);
                    let mut p = pos;
                    while (buf.len() as u64) < want {
                        let &(source_start, source_end, source) = source_at(p)?;
                        let from = p - source_start;
                        let take = (source_end - p).min(want - buf.len() as u64);
                        let (_, bytes) = self
                            .get(
                                source,
                                GetOptions {
                                    range: Some(from..from + take),
                                    ..GetOptions::default()
                                },
                            )
                            .await?
                            .bytes()
                            .await?
                            .ok_or_else(|| StoreError::NotFound {
                                key: source.clone(),
                            })?;
                        buf.extend_from_slice(&bytes);
                        p += take;
                    }
                    let len = buf.len() as u64;
                    let part = self
                        .client
                        .upload_part()
                        .bucket(&self.bucket)
                        .key(dest)
                        .upload_id(&upload_id)
                        .part_number(part_number)
                        .body(S3ByteStream::from(Bytes::from(buf)))
                        .content_length(i64::try_from(len).map_err(StoreError::other)?)
                        .send()
                        .await
                        .map_err(|e| classify_error("s3 upload part", &e))?;
                    parts.push(
                        aws_sdk_s3::types::CompletedPart::builder()
                            .e_tag(part.e_tag().unwrap_or("").to_owned())
                            .part_number(part_number)
                            .build(),
                    );
                    pos += len;
                }
                part_number += 1;
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            let _ = self.abort_multipart(dest, &upload_id).await;
            return Err(e);
        }
        let completed = aws_sdk_s3::types::CompletedMultipartUpload::builder()
            .set_parts(Some(parts))
            .build();
        let resp = match self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(dest)
            .upload_id(&upload_id)
            .multipart_upload(completed)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let _ = self.abort_multipart(dest, &upload_id).await;
                return Err(classify_error("s3 complete multipart", &e));
            }
        };
        let etag = resp.e_tag().map(|s| s.trim_matches('"').to_owned());
        Ok(ObjectMeta {
            key: dest.into(),
            size: total,
            version: Version::new(etag.as_deref().unwrap_or("")),
        })
    }

    async fn signed_get_url(&self, key: &str, ttl: Duration) -> Result<Option<String>> {
        let presigning = PresigningConfig::expires_in(ttl)
            .map_err(|e| StoreError::other(anyhow::anyhow!("presigning config: {e}")))?;
        let presigned = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .presigned(presigning)
            .await
            .map_err(|e| StoreError::other(anyhow::anyhow!("presigning: {e}")))?;
        Ok(Some(presigned.uri().to_owned()))
    }
}

/// State for the lazy list stream.
struct ListState {
    client: S3Client,
    bucket: String,
    prefix: String,
    start_after: Option<String>,
    continuation_token: Option<String>,
    started: bool,
    buffer: std::vec::IntoIter<Result<ObjectMeta>>,
}

// ---- multipart upload (Overwrite only) ---------------------------------

impl S3Store {
    async fn multipart_put(
        &self,
        key: &str,
        body: S3ByteStream,
        len: u64,
        opts: &PutOptions,
    ) -> Result<ObjectMeta> {
        use tokio::io::AsyncReadExt;

        let mut create = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(key);

        if let Some(ct) = opts.content_type {
            create = create.content_type(ct);
        }

        let upload = create
            .send()
            .await
            .map_err(|e| classify_error("s3 create multipart", &e))?;

        let upload_id = upload
            .upload_id()
            .ok_or_else(|| {
                StoreError::other(anyhow::anyhow!("no upload_id from CreateMultipartUpload"))
            })?
            .to_owned();

        let part_size = self.multipart_part_size;
        let mut part_number = 1i32;
        let mut uploaded_parts: Vec<aws_sdk_s3::types::CompletedPart> = Vec::new();
        let mut remaining = len;

        let mut reader = body.into_async_read();

        while remaining > 0 {
            let this_part = part_size.min(remaining);
            let to_read = usize::try_from(this_part).map_err(StoreError::other)?;
            let mut buf = vec![0u8; to_read];
            let mut read_total = 0;

            while read_total < to_read {
                let n = match reader
                    .read(buf.get_mut(read_total..).ok_or_else(|| {
                        StoreError::other(anyhow::anyhow!("multipart read exceeded buffer"))
                    })?)
                    .await
                {
                    Ok(n) => n,
                    Err(e) => {
                        let _ = self.abort_multipart(key, &upload_id).await;
                        return Err(StoreError::other(anyhow::anyhow!("multipart read: {e}")));
                    }
                };
                if n == 0 {
                    break;
                }
                read_total += n;
            }

            if read_total == 0 {
                break;
            }
            buf.truncate(read_total);
            let actual = read_total as u64;

            let part = match self
                .client
                .upload_part()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(&upload_id)
                .part_number(part_number)
                .body(S3ByteStream::from(Bytes::from(buf)))
                .content_length(i64::try_from(actual).map_err(StoreError::other)?)
                .send()
                .await
            {
                Ok(p) => p,
                Err(e) => {
                    let _ = self.abort_multipart(key, &upload_id).await;
                    return Err(classify_error("s3 upload part", &e));
                }
            };

            let etag = part.e_tag().unwrap_or("").to_owned();
            uploaded_parts.push(
                aws_sdk_s3::types::CompletedPart::builder()
                    .e_tag(etag)
                    .part_number(part_number)
                    .build(),
            );

            remaining -= actual;
            part_number += 1;
        }

        let completed = aws_sdk_s3::types::CompletedMultipartUpload::builder()
            .set_parts(Some(uploaded_parts))
            .build();

        let resp = match self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(&upload_id)
            .multipart_upload(completed)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                let _ = self.abort_multipart(key, &upload_id).await;
                return Err(classify_error("s3 complete multipart", &e));
            }
        };

        let etag = resp.e_tag().map(|s| s.trim_matches('"').to_owned());
        Ok(ObjectMeta {
            key: key.into(),
            size: len,
            version: Version::new(etag.as_deref().unwrap_or("")),
        })
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        self.client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .upload_id(upload_id)
            .send()
            .await
            .map_err(|e| classify_error("abort multipart", &e))?;
        Ok(())
    }
}

fn static_credentials(
    access_key: &str,
    secret_key: &str,
    session_token: Option<String>,
) -> Credentials {
    Credentials::new(access_key, secret_key, session_token, None, "walgit-static")
}

// ---- rustfs compatibility notes (integration testing) -------------------
//
// 1. Presigned URLs: rustfs honors SigV4 presigned GET URLs with conditional
//    headers (If-None-Match, If-Match, Range) in SignedHeaders.
// 2. If-None-Match: * on PUT: 412 "PreconditionFailed" when object exists.
// 3. If-Match: <etag> on PUT: 412 when ETag mismatch.
// 4. 304 Not Modified: HTTP 304 with ETag header, empty body.
// 5. ListObjectsV2: StartAfter, ContinuationToken, IsTruncated/NextToken OK.
// 6. DeleteObject: idempotent for absent keys (204).
// 7. Multipart: CreateMultipartUpload + UploadPart + CompleteMultipartUpload
//    supported. No conditional headers on Create/Complete (same as real S3).
// 8. ETags: quoted, MD5 for single-PUT, compound for multipart. Quotes
//    stripped consistently in our Version.
// 9. force_path_style: required for rustfs local dev.

#[cfg(test)]
mod tests {
    use super::*;

    use aws_sdk_s3::error::SdkError;
    use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Error;
    use aws_sdk_s3::operation::put_object::PutObjectError;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A fake S3 that answers every request with one status and error code.
    /// Bound on an ephemeral port; the accept loop dies with the test runtime.
    async fn fake_s3(status: u16, code: &'static str) -> S3Client {
        let (endpoint, _) = counting_fake_s3(status, code).await;
        client_for(&endpoint)
    }

    async fn counting_fake_s3(status: u16, code: &'static str) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let attempts = Arc::new(AtomicUsize::new(0));
        let seen = attempts.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let seen = seen.clone();
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = [0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    seen.fetch_add(1, Ordering::SeqCst);
                    let body = format!(
                        "<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>fake</Message></Error>"
                    );
                    let resp = format!(
                        "HTTP/1.1 {status} Fake\r\nContent-Type: application/xml\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("http://127.0.0.1:{port}"), attempts)
    }

    /// SDK retries are disabled so each test observes exactly the error the
    /// service produced; walgit's own retry layer is what these tests cover.
    fn client_for(endpoint: &str) -> S3Client {
        client_for_attempts(endpoint, 1)
    }

    fn client_for_attempts(endpoint: &str, max_attempts: u32) -> S3Client {
        let conf = aws_sdk_s3::config::Config::builder()
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .credentials_provider(static_credentials("test", "test", None))
            .endpoint_url(endpoint)
            .force_path_style(true)
            .retry_config(
                aws_sdk_s3::config::retry::RetryConfig::standard().with_max_attempts(max_attempts),
            )
            .behavior_version_latest()
            .build();
        S3Client::from_conf(conf)
    }

    fn store_for_attempts(endpoint: &str, max_retries: u32) -> S3Store {
        S3Store {
            client: client_for_attempts(endpoint, WRITE_ATTEMPTS),
            read_client: client_for_attempts(endpoint, max_retries.saturating_add(1)),
            bucket: "b".into(),
            http: reqwest::Client::new(),
            multipart_threshold: u64::MAX,
            multipart_part_size: 8 * 1024 * 1024,
            max_retries,
            limits: silence::LIMITS,
        }
    }

    #[tokio::test]
    async fn reads_follow_max_retries_and_writes_keep_their_attempts() {
        let (endpoint, attempts) = counting_fake_s3(503, "SlowDown").await;
        let store = store_for_attempts(&endpoint, 2);

        assert!(store.head("k").await.unwrap_err().is_retryable());
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        attempts.store(0, Ordering::SeqCst);
        assert!(
            store
                .put(
                    "k",
                    PutBody::Bytes(bytes::Bytes::from_static(b"x")),
                    PutMode::Create.into(),
                )
                .await
                .unwrap_err()
                .is_retryable()
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        attempts.store(0, Ordering::SeqCst);
        assert!(store.delete("k", None).await.unwrap_err().is_retryable());
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        attempts.store(0, Ordering::SeqCst);
        assert!(get_error(&store).await.is_retryable());
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        let zero = store_for_attempts(&endpoint, 0);
        attempts.store(0, Ordering::SeqCst);
        assert!(zero.head("k").await.unwrap_err().is_retryable());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);

        attempts.store(0, Ordering::SeqCst);
        assert!(get_error(&zero).await.is_retryable());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    /// The SDK has one retry quota for each partition name in the process.
    #[tokio::test]
    async fn failed_reads_leave_the_retry_quota_of_the_writes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let puts = Arc::new(AtomicUsize::new(0));
        let seen = puts.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let seen = seen.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let read = sock.read(&mut buf).await.unwrap_or(0);
                    let is_put = buf[..read].starts_with(b"PUT");
                    let status = if is_put && seen.fetch_add(1, Ordering::SeqCst) > 0 {
                        "200 OK\r\nETag: \"1\""
                    } else {
                        "503 Busy"
                    };
                    let answer = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = sock.write_all(answer.as_bytes()).await;
                });
            }
        });
        let cfg = walgit_config::S3Config {
            endpoint,
            // The other tests of this process use the quota of their own region.
            region: "retry-quota".into(),
            force_path_style: true,
            ..Default::default()
        };
        let (client, read_client) = clients(
            &cfg,
            &static_credentials("test", "test", None),
            8,
            silence::LIMITS,
        );
        let store = S3Store {
            client,
            read_client,
            ..store_for_attempts(&cfg.endpoint, 8)
        };

        let heads = futures::future::join_all((0..100).map(|_| store.head("k"))).await;
        assert!(heads.iter().all(Result::is_err));
        let body = PutBody::Bytes(Bytes::from_static(b"x"));
        let put = store.put("k", body, PutMode::Create.into()).await;
        assert!(
            put.is_ok(),
            "{put:?} after {} attempts",
            puts.load(Ordering::SeqCst)
        );
    }

    /// A URL is valid for one minute, and the attempts of one GET can take longer.
    #[tokio::test]
    async fn each_attempt_of_a_get_signs_its_own_url() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let store = store_for_attempts(&endpoint, 1);
        let server = async {
            let mut dates = Vec::new();
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 8192];
                let read = sock.read(&mut buf).await.unwrap();
                let request = String::from_utf8_lossy(&buf[..read]).into_owned();
                let (_, date) = request.split_once("X-Amz-Date=").unwrap();
                dates.push(date.split(['&', ' ']).next().unwrap().to_owned());
                // The date of a signature has a resolution of one second.
                tokio::time::sleep(Duration::from_millis(1100)).await;
                let busy = "HTTP/1.1 503 Busy\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                sock.write_all(busy.as_bytes()).await.unwrap();
            }
            dates
        };
        let both = Box::pin(async { tokio::join!(get_error(&store), server) });
        let (error, dates) = tokio::time::timeout(Duration::from_secs(30), both)
            .await
            .expect("the GET makes a second attempt");
        assert!(error.is_retryable());
        assert_ne!(
            dates[0], dates[1],
            "the second attempt reuses the first URL"
        );
    }

    /// A signed URL gives read access to its object while it is valid.
    #[tokio::test]
    async fn no_error_and_no_log_line_of_a_get_has_the_signed_url() {
        use futures::TryStreamExt;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let logs = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(std::sync::Mutex::new(logs.reopen().unwrap()))
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let store = store_for_attempts(&endpoint, 1);
        let server = async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 8192];
            assert!(sock.read(&mut buf).await.unwrap() > 0);
            let short = "HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\nshort";
            sock.write_all(short.as_bytes()).await.unwrap();
        };
        let both = Box::pin(async { tokio::join!(store.get("k", GetOptions::default()), server) });
        let (got, ()) = both.await;
        let GetResult::Object { body, .. } = got.unwrap() else {
            panic!("the service sends an object");
        };
        let broken = body.try_collect::<Vec<_>>().await.unwrap_err();
        // The server is gone, so the port refuses each attempt.
        let refused = get_error(&store).await;
        assert!(broken.is_retryable() && refused.is_retryable());

        let log = std::fs::read_to_string(logs.path()).unwrap();
        assert!(log.contains("retrying failed s3 get key=\"k\""), "{log}");
        for text in [format!("{broken:?}"), format!("{refused:?}"), log] {
            assert!(!text.contains("X-Amz-"), "{text}");
        }
    }

    async fn get_error(store: &S3Store) -> StoreError {
        let got = store.get("k", GetOptions::default()).await;
        got.err().expect("the fake service fails every request")
    }

    async fn put_error(client: &S3Client) -> SdkError<PutObjectError> {
        client
            .put_object()
            .bucket("b")
            .key("k")
            .body(S3ByteStream::from_static(b"x"))
            .send()
            .await
            .expect_err("the fake service fails every request")
    }

    async fn list_error(client: &S3Client) -> SdkError<ListObjectsV2Error> {
        client
            .list_objects_v2()
            .bucket("b")
            .send()
            .await
            .expect_err("the fake service fails every request")
    }

    #[tokio::test]
    async fn throttling_is_retryable() {
        let client = fake_s3(503, "SlowDown").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn server_fault_is_retryable() {
        let client = fake_s3(500, "InternalError").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn a_transient_status_without_a_known_code_is_retryable() {
        let client = fake_s3(504, "SomethingUnrecognised").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn an_unreachable_endpoint_is_retryable() {
        // Nothing listens on port 1: a dispatch failure, no response at all.
        let client = client_for("http://127.0.0.1:1");
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn denied_is_permanent() {
        let client = fake_s3(403, "AccessDenied").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::Other(_)
        ));
    }

    #[tokio::test]
    async fn a_failed_precondition_stays_a_failed_precondition() {
        let client = fake_s3(412, "PreconditionFailed").await;
        assert!(matches!(
            classify_put_error("k", &put_error(&client).await),
            StoreError::PreconditionFailed { .. }
        ));
    }

    #[tokio::test]
    async fn a_conditional_conflict_is_not_a_failed_precondition() {
        let client = fake_s3(409, "ConditionalRequestConflict").await;
        assert!(classify_put_error("k", &put_error(&client).await).is_conflict());
    }

    #[tokio::test]
    async fn a_throttled_list_is_retryable() {
        let client = fake_s3(503, "SlowDown").await;
        assert!(matches!(
            classify_list_error(&list_error(&client).await),
            StoreError::Retryable(_)
        ));
    }

    #[tokio::test]
    async fn a_denied_list_is_permanent() {
        let client = fake_s3(403, "AccessDenied").await;
        assert!(matches!(
            classify_list_error(&list_error(&client).await),
            StoreError::Other(_)
        ));
    }

    #[test]
    fn transient_codes_are_recognised() {
        for code in [
            "SlowDown",
            "InternalError",
            "ServiceUnavailable",
            "RequestTimeout",
            "RequestLimitExceeded",
            "ThrottlingException",
            "TooManyRequests",
        ] {
            assert!(is_transient_code(code), "{code} should be transient");
        }
    }

    #[test]
    fn permanent_codes_are_not_transient() {
        for code in [
            "AccessDenied",
            "NoSuchBucket",
            "NoSuchKey",
            "PreconditionFailed",
            "InvalidAccessKeyId",
            "EntityTooLarge",
        ] {
            assert!(!is_transient_code(code), "{code} should be permanent");
        }
    }

    #[test]
    fn transient_statuses_are_recognised() {
        for status in [429, 500, 502, 503, 504] {
            assert!(is_transient_status(status), "{status} should be transient");
        }
        for status in [400, 403, 404, 409, 412] {
            assert!(!is_transient_status(status), "{status} should be permanent");
        }
    }

    #[test]
    fn static_credentials_include_session_token_when_present() {
        let creds = static_credentials("access", "secret", Some("session".into()));

        assert_eq!(creds.access_key_id(), "access");
        assert_eq!(creds.secret_access_key(), "secret");
        assert_eq!(creds.session_token(), Some("session"));
    }

    #[test]
    fn static_credentials_work_without_session_token() {
        let creds = static_credentials("access", "secret", None);

        assert_eq!(creds.access_key_id(), "access");
        assert_eq!(creds.secret_access_key(), "secret");
        assert_eq!(creds.session_token(), None);
    }

    const SHORT: silence::Limits = silence::Limits {
        silence: Duration::from_millis(300),
        long_silence: Duration::from_mins(10),
    };

    /// Reads each request, sends `answer` and then keeps the connection open.
    async fn silent_s3(answer: &'static str) -> (String, Arc<AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let seen = connections.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                seen.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(answer.as_bytes()).await;
                    while sock.read(&mut buf).await.is_ok_and(|read| read > 0) {}
                });
            }
        });
        (endpoint, connections)
    }

    /// The clients of production with short limits. `region` has its own retry quota.
    fn quiet_store(endpoint: String, region: &str) -> S3Store {
        let cfg = walgit_config::S3Config {
            endpoint,
            region: region.into(),
            force_path_style: true,
            ..Default::default()
        };
        let creds = static_credentials("test", "test", None);
        let (client, read_client) = clients(&cfg, &creds, 1, SHORT);
        S3Store {
            client,
            read_client,
            limits: SHORT,
            multipart_threshold: 1024,
            ..store_for_attempts(&cfg.endpoint, 1)
        }
    }

    #[tokio::test]
    async fn a_silent_service_ends_each_request() {
        let (endpoint, _) = silent_s3("").await;
        let store = quiet_store(endpoint, "silent");
        let put = |len: usize| {
            let body = PutBody::Bytes(Bytes::from(vec![0u8; len]));
            store.put("k", body, PutMode::Overwrite.into())
        };
        let all = Box::pin(async {
            tokio::join!(
                async { store.head("k").await.unwrap_err() },
                async { store.list("p", None).next().await.unwrap().unwrap_err() },
                async { store.list_prefixes("p").await.unwrap_err() },
                async { put(1).await.unwrap_err() },
                async { put(2048).await.unwrap_err() },
                async { store.delete("k", None).await.unwrap_err() },
                get_error(&store),
            )
        });
        let (head, list, prefixes, small, large, delete, get) =
            tokio::time::timeout(Duration::from_secs(20), all)
                .await
                .expect("a request has no limit");
        for error in [head, list, prefixes, small, large, delete, get] {
            assert!(error.is_retryable(), "{error:?}");
        }
    }

    #[tokio::test]
    async fn a_get_body_ends_only_without_progress() {
        let pieces = futures::stream::iter(0..8).then(|_| async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Ok(Bytes::from_static(b"x"))
        });
        let slow = limited_body(pieces, SHORT.silence);
        assert_eq!(util::collect(slow, 8).await.unwrap().len(), 8);

        let first = futures::stream::iter([Ok(Bytes::from_static(b"x"))]);
        let mut stopped = limited_body(first.chain(futures::stream::pending()), SHORT.silence);
        assert!(stopped.next().await.unwrap().is_ok());
        let error = tokio::time::timeout(Duration::from_secs(20), stopped.next()).await;
        let error = error.expect("the body has no limit").unwrap().unwrap_err();
        assert!(error.is_retryable());
        assert!(stopped.next().await.is_none());
    }

    #[tokio::test]
    async fn a_silent_list_body_is_retryable() {
        let part = "HTTP/1.1 200 OK\r\nContent-Length: 900\r\n\r\n<?xml version=\"1.0\"?>";
        let (endpoint, _) = silent_s3(part).await;
        let store = quiet_store(endpoint, "silent-body");
        let mut list = store.list("p", None);
        let item = tokio::time::timeout(Duration::from_secs(20), list.next()).await;
        let error = item.expect("the body has no limit").unwrap().unwrap_err();
        assert!(error.is_retryable(), "{error:?}");
    }

    #[tokio::test]
    async fn a_delete_without_an_answer_is_not_repeated() {
        let (endpoint, connections) = silent_s3("").await;
        let store = quiet_store(endpoint, "silent-delete");
        let deleted = tokio::time::timeout(Duration::from_secs(20), store.delete("k", None)).await;
        assert!(
            deleted
                .expect("a request has no limit")
                .unwrap_err()
                .is_retryable()
        );
        assert_eq!(connections.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_get_with_a_silent_body_ends() {
        let part = "HTTP/1.1 200 OK\r\nContent-Length: 900\r\n\r\nx";
        let (endpoint, _) = silent_s3(part).await;
        let mut store = quiet_store(endpoint, "silent-get-body");
        store.limits.silence = Duration::from_secs(1);
        let got = store.get("k", GetOptions::default()).await.unwrap();
        let body = tokio::time::timeout(Duration::from_secs(20), got.bytes()).await;
        let error = body.expect("the body has no limit").unwrap_err();
        assert!(error.is_retryable(), "{error:?}");
    }

    /// The HTTP client gets the body in pieces of 64 KiB.
    #[tokio::test]
    async fn an_upload_sends_each_piece() {
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        // Above 1 MiB, thus with the long limit.
        let sent: Vec<u8> = (0..=250).cycle().take(1024 * 1024 + 7).collect();
        let len = sent.len();
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let mut sock = tokio::io::BufReader::new(sock);
            let mut line = String::new();
            while sock.read_line(&mut line).await.unwrap() > 2 {
                line.clear();
            }
            let mut received = Vec::new();
            let mut body = (&mut sock).take(len as u64);
            body.read_to_end(&mut received).await.unwrap();
            let answer = b"HTTP/1.1 200 OK\r\nETag: \"1\"\r\nContent-Length: 0\r\n\r\n";
            sock.write_all(answer).await.unwrap();
            received
        });
        let store = quiet_store(endpoint, "pieces");
        let body = PutBody::Bytes(Bytes::from(sent.clone()));
        let put = store.put("k", body, PutMode::Create.into());
        let put = tokio::time::timeout(Duration::from_secs(20), put).await;
        put.expect("the upload does not end").unwrap();
        assert!(server.await.unwrap() == sent, "the service got other bytes");
    }
}
