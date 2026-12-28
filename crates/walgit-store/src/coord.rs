//! Coordination primitives (CAS loop, Lease) built on [`crate::ObjectStore`].
//!
//! Every read of a repo starts with a freshness check on `manifest.pb`
//! (conditional GET). Mutations go through [`cas_update`], a generic
//! read-modify-write loop that re-reads on `PreconditionFailed` and backs off
//! on `Retryable`. Leases are protobuf objects under `leases/` acquired by
//! `Create` or by `Update` over an expired lease, renewed by CAS heartbeat.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use prost::Message;
use tokio::sync::Mutex;

use crate::{DynStore, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, StoreError, Version};
use walgit_proto::time;
use walgit_proto::v1::Lease;

/// Small clock-skew grace: only steal a lease once this much past its expiry,
/// so a holder whose clock is slightly ahead does not have its lease ripped
/// away while it is still legitimately active.
const LEASE_SKEW_TOLERANCE: Duration = Duration::from_secs(2);

#[derive(Debug, thiserror::Error)]
pub enum CoordError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("operation aborted")]
    Aborted,
    #[error("lease lost")]
    LeaseLost,
    #[error("retries exhausted on {key} after {attempts} attempts")]
    RetriesExhausted { key: String, attempts: u32 },
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

// ---------------------------------------------------------------------------
// Generic CAS loop
// ---------------------------------------------------------------------------

/// Generic read-modify-write CAS loop on a protobuf object.
///
/// `f(None)` is called when the object is absent. Returning `None` from `f`
/// aborts with `Ok(None)`. Returning `Some(new)` writes `new` with `Create` if
/// the object was absent or `Update(version)` if it existed. On
/// `PreconditionFailed` the loop re-reads and retries (counted); on `Retryable`
/// or `Conflict` it sleeps with jittered backoff then retries. After `max_retries` retries
/// the error is [`CoordError::RetriesExhausted`].
pub async fn cas_update<T, F>(
    store: &dyn ObjectStore,
    key: &str,
    max_retries: u32,
    mut f: F,
) -> Result<Option<(ObjectMeta, T)>, CoordError>
where
    T: prost::Message + Default,
    F: FnMut(Option<&T>) -> Result<Option<T>, CoordError>,
{
    let mut attempts: u32 = 0;
    loop {
        let current = get_message::<T>(store, key).await?;
        let new = match f(current.as_ref().map(|(_, t)| t)) {
            Ok(None) => return Ok(None),
            Ok(Some(new)) => new,
            Err(e) => return Err(e),
        };
        let mode = match &current {
            Some((meta, _)) => PutMode::Update(meta.version.clone()),
            None => PutMode::Create,
        };
        let encoded = new.encode_to_vec();
        match store.put_bytes(key, encoded, mode).await {
            Ok(meta) => return Ok(Some((meta, new))),
            Err(StoreError::PreconditionFailed { .. }) => {
                attempts += 1;
                if attempts > max_retries {
                    return Err(CoordError::RetriesExhausted {
                        key: key.to_string(),
                        attempts,
                    });
                }
                // re-read on next iteration
            }
            Err(StoreError::Retryable(_) | StoreError::Conflict { .. }) => {
                attempts += 1;
                if attempts > max_retries {
                    return Err(CoordError::RetriesExhausted {
                        key: key.to_string(),
                        attempts,
                    });
                }
                let d = crate::util::backoff(
                    attempts - 1,
                    Duration::from_millis(5),
                    Duration::from_millis(100),
                );
                tokio::time::sleep(d).await;
            }
            Err(e) => return Err(CoordError::Store(e)),
        }
    }
}

/// Read a protobuf object with its version. `Ok(None)` if absent.
pub async fn get_message<T>(
    store: &dyn ObjectStore,
    key: &str,
) -> Result<Option<(ObjectMeta, T)>, CoordError>
where
    T: prost::Message + Default,
{
    match store.get_bytes(key).await? {
        None => Ok(None),
        Some((meta, bytes)) => {
            let msg = T::decode(bytes)?;
            Ok(Some((meta, msg)))
        }
    }
}

/// Read a protobuf object only if its version changed since `known`.
/// `Ok(None)` if unchanged. An absent object gives [`StoreError::NotFound`].
pub async fn get_message_if_changed<T>(
    store: &dyn ObjectStore,
    key: &str,
    known: &Version,
) -> Result<Option<(ObjectMeta, T)>, CoordError>
where
    T: prost::Message + Default,
{
    match store.get_if_changed(key, known).await {
        Ok(None) => Ok(None),
        Err(e) => Err(CoordError::Store(e)),
        Ok(Some((meta, bytes))) => {
            let msg = T::decode(bytes)?;
            Ok(Some((meta, msg)))
        }
    }
}

// ---------------------------------------------------------------------------
// Lease
// ---------------------------------------------------------------------------

fn make_lease(holder: &str, purpose: &str, now: SystemTime, ttl: Duration, epoch: u64) -> Lease {
    Lease {
        holder: holder.to_string(),
        purpose: purpose.to_string(),
        acquired_at: Some(time::from_system(now)),
        expires_at: Some(time::from_system(now + ttl)),
        epoch,
    }
}

/// A held lease. Drop performs a best-effort release when inside a Tokio
/// runtime; call [`LeaseGuard::release`] for a confirmed release.
pub struct LeaseGuard {
    store: DynStore,
    key: String,
    holder: String,
    purpose: String,
    version: Version,
    expires_at: SystemTime,
    epoch: u64,
    took_over: bool,
    /// Heartbeats whose outcome is unknown: any one of them can be the stored lease.
    unresolved: Vec<Lease>,
    /// Set by `release` / `Drop` so the other path is a no-op. Also read by the
    /// heartbeat task to know when to stop.
    released: AtomicBool,
}

impl LeaseGuard {
    #[expect(
        clippy::too_many_arguments,
        reason = "Lease construction collects its store identity and timing in one place"
    )]
    fn new(
        store: DynStore,
        key: &str,
        holder: &str,
        purpose: &str,
        version: Version,
        now: SystemTime,
        ttl: Duration,
        epoch: u64,
    ) -> Self {
        LeaseGuard {
            store,
            key: key.to_string(),
            holder: holder.to_string(),
            purpose: purpose.to_string(),
            version,
            expires_at: now + ttl,
            epoch,
            took_over: epoch > 0,
            unresolved: Vec::new(),
            released: AtomicBool::new(false),
        }
    }

    /// CAS-extend `expires_at` and increment `epoch`. A `PreconditionFailed`
    /// returns [`CoordError::LeaseLost`] unless the stored lease is ours: the
    /// one we just wrote (our landed write answering a retry), or an earlier
    /// heartbeat that ended in a store error and landed all the same. The
    /// latter is where this heartbeat goes on from.
    pub async fn heartbeat(&mut self, ttl: Duration) -> Result<(), CoordError> {
        let now = SystemTime::now();
        self.epoch += 1;
        let lease = make_lease(&self.holder, &self.purpose, now, ttl, self.epoch);
        // Recorded before the write, so that a cancelled call leaves it here too.
        self.unresolved.push(lease.clone());
        loop {
            let mode = PutMode::Update(self.version.clone());
            let put = self
                .store
                .put_bytes(&self.key, lease.encode_to_vec(), mode)
                .await;
            let version = match put {
                Ok(meta) => meta.version,
                Err(StoreError::PreconditionFailed { .. }) => {
                    match get_message::<Lease>(self.store.as_ref(), &self.key).await? {
                        Some((meta, stored)) if stored == lease => meta.version,
                        Some((meta, stored)) if self.unresolved.contains(&stored) => {
                            // The others were conditional on an older version: they cannot land
                            // any more, and a second 412 finds this lease or a lost one.
                            self.version = meta.version;
                            self.unresolved = vec![lease.clone()];
                            continue;
                        }
                        _ => return Err(CoordError::LeaseLost),
                    }
                }
                Err(e) => return Err(CoordError::Store(e)),
            };
            self.version = version;
            self.expires_at = now + ttl;
            self.unresolved.clear();
            return Ok(());
        }
    }

    /// Confirmed CAS delete. Consumes the guard. `Ok(())` even if the lease was
    /// already stolen (the desired end state — no one holds it in our name).
    pub async fn release(self) -> Result<(), CoordError> {
        self.released.store(true, Ordering::SeqCst);
        let version = self.version.clone();
        delete_own(self.store.as_ref(), &self.key, version, &self.unresolved).await
    }

    /// Spawn a background task that calls [`heartbeat`](Self::heartbeat) every
    /// `every` with `ttl` until the guard is released or the lease is lost.
    ///
    /// Called as `LeaseGuard::spawn_heartbeat(guard, every, ttl)`. (Rust does
    /// not allow `Arc<Mutex<Self>>` as a `self` receiver, so this is an
    /// associated function rather than a method.)
    pub fn spawn_heartbeat(
        guard: Arc<Mutex<Self>>,
        every: Duration,
        ttl: Duration,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let mut g = guard.lock().await;
                if g.released.load(Ordering::SeqCst) {
                    break;
                }
                match g.heartbeat(ttl).await {
                    Ok(()) => {}
                    Err(CoordError::LeaseLost) => {
                        g.released.store(true, Ordering::SeqCst);
                        tracing::warn!(key = %g.key, "lease lost during heartbeat");
                        break;
                    }
                    Err(e) => {
                        // Transient store error: keep trying; the store may recover.
                        tracing::debug!(key = %g.key, error = %e, "heartbeat transient error");
                    }
                }
            }
        })
    }

    pub fn holder(&self) -> &str {
        &self.holder
    }

    pub fn expires_at(&self) -> SystemTime {
        self.expires_at
    }

    /// The holder before this one did not release its lease, so its process ended or hung.
    /// An error, a cancelled unit and a shutdown release it.
    pub fn took_over(&self) -> bool {
        self.took_over
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if self.released.swap(true, Ordering::SeqCst) {
            return;
        }
        // Best-effort release when inside a Tokio runtime.
        let store = self.store.clone();
        let key = self.key.clone();
        let version = self.version.clone();
        let unresolved = std::mem::take(&mut self.unresolved);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            drop(handle.spawn(async move {
                let _ = delete_own(store.as_ref(), &key, version, &unresolved).await;
            }));
        }
    }
}

/// Delete the lease of a guard: the one at `version`, or the heartbeat of `unresolved` that
/// landed in its place. No other lease goes. One read is enough, because all these heartbeats
/// were conditional on `version`: after one of them, no other can land.
async fn delete_own(
    store: &dyn ObjectStore,
    key: &str,
    version: Version,
    unresolved: &[Lease],
) -> Result<(), CoordError> {
    let mut deleted = store.delete(key, Some(version)).await;
    if matches!(deleted, Err(StoreError::PreconditionFailed { .. }))
        && let Some((meta, stored)) = get_message::<Lease>(store, key).await?
        && unresolved.contains(&stored)
    {
        deleted = store.delete(key, Some(meta.version)).await;
    }
    match deleted {
        Ok(()) | Err(StoreError::PreconditionFailed { .. } | StoreError::NotFound { .. }) => Ok(()),
        Err(e) => Err(CoordError::Store(e)),
    }
}

/// After a lease write answered `PreconditionFailed`: did our own write land?
/// A client library that retries a conditional PUT whose first reply was lost
/// gets 412 from that landed write. `Some(version)` when the stored lease is
/// exactly the one we wrote (its `acquired_at` makes it ours alone).
async fn landed(
    store: &dyn ObjectStore,
    key: &str,
    ours: &Lease,
) -> Result<Option<Version>, CoordError> {
    Ok(get_message::<Lease>(store, key)
        .await?
        .and_then(|(meta, stored)| (stored == *ours).then_some(meta.version)))
}

/// Try to acquire a lease. Returns `Ok(Some(guard))` on success, `Ok(None)` if
/// the lease is held by someone else and not expired.
pub async fn try_acquire(
    store: DynStore,
    key: &str,
    holder: &str,
    purpose: &str,
    ttl: Duration,
) -> Result<Option<LeaseGuard>, CoordError> {
    let now = SystemTime::now();
    let current = get_message::<Lease>(store.as_ref(), key).await?;
    match current {
        None => {
            let lease = make_lease(holder, purpose, now, ttl, 0);
            let encoded = lease.encode_to_vec();
            let version = match store.put_bytes(key, encoded, PutMode::Create).await {
                Ok(meta) => meta.version,
                Err(StoreError::PreconditionFailed { .. } | StoreError::Conflict { .. }) => {
                    match landed(store.as_ref(), key, &lease).await? {
                        Some(version) => version,
                        None => return Ok(None),
                    }
                }
                Err(e) => return Err(CoordError::Store(e)),
            };
            Ok(Some(LeaseGuard::new(
                store, key, holder, purpose, version, now, ttl, 0,
            )))
        }
        Some((meta, existing)) => {
            let expires_at = existing
                .expires_at
                .as_ref()
                .map_or(UNIX_EPOCH, time::to_system);
            if now >= expires_at + LEASE_SKEW_TOLERANCE {
                let epoch = existing.epoch + 1;
                let lease = make_lease(holder, purpose, now, ttl, epoch);
                let encoded = lease.encode_to_vec();
                let version = match store
                    .put_bytes(key, encoded, PutMode::Update(meta.version.clone()))
                    .await
                {
                    Ok(new_meta) => new_meta.version,
                    Err(StoreError::PreconditionFailed { .. } | StoreError::Conflict { .. }) => {
                        match landed(store.as_ref(), key, &lease).await? {
                            Some(version) => version,
                            None => return Ok(None),
                        }
                    }
                    Err(e) => return Err(CoordError::Store(e)),
                };
                Ok(Some(LeaseGuard::new(
                    store, key, holder, purpose, version, now, ttl, epoch,
                )))
            } else {
                Ok(None)
            }
        }
    }
}

/// Acquire a lease, polling with jittered backoff until `wait_up_to` elapses.
/// Returns `Ok(Some(guard))` on success, `Ok(None)` on timeout.
pub async fn acquire(
    store: DynStore,
    key: &str,
    holder: &str,
    purpose: &str,
    ttl: Duration,
    wait_up_to: Duration,
) -> Result<Option<LeaseGuard>, CoordError> {
    let deadline = tokio::time::Instant::now() + wait_up_to;
    let mut attempt: u32 = 0;
    loop {
        if let Some(guard) = try_acquire(store.clone(), key, holder, purpose, ttl).await? {
            return Ok(Some(guard));
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Ok(None);
        }
        let sleep = crate::util::backoff(
            attempt,
            Duration::from_millis(10),
            Duration::from_millis(200),
        );
        let remaining = deadline.saturating_duration_since(now);
        tokio::time::sleep(sleep.min(remaining)).await;
        attempt += 1;
    }
}

/// A process-stable identity: explicit `WALGIT_INSTANCE_NAME`/`WALGIT_INSTANCE_ID`,
/// else `HOSTNAME`/pid, else a random UUID. Computed once and cached.
pub fn instance_id() -> &'static str {
    static ID: LazyLock<String> = LazyLock::new(|| {
        if let (Ok(name), Ok(inst)) = (
            std::env::var("WALGIT_INSTANCE_NAME"),
            std::env::var("WALGIT_INSTANCE_ID"),
        ) && !name.is_empty()
            && !inst.is_empty()
        {
            return format!("{name}/{inst}");
        }
        if let Ok(h) = std::env::var("HOSTNAME")
            && !h.is_empty()
        {
            return format!("{h}/{}", std::process::id());
        }
        uuid::Uuid::new_v4().to_string()
    });
    &ID
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::{FaultPlan, FaultStore};
    use crate::memory::MemoryStore;
    use walgit_proto::v1::RepoCatalog;

    fn dyn_store() -> DynStore {
        MemoryStore::shared() as DynStore
    }

    /// Applies every write, then answers the next `answer_412` of them with
    /// `PreconditionFailed`: a client library's retry of a write that landed.
    struct LandedThen412 {
        inner: DynStore,
        answer_412: std::sync::atomic::AtomicUsize,
    }

    impl LandedThen412 {
        fn new(n: usize) -> Arc<Self> {
            Arc::new(LandedThen412 {
                inner: dyn_store(),
                answer_412: std::sync::atomic::AtomicUsize::new(n),
            })
        }
        fn lie(&self, key: &str) -> crate::Result<()> {
            let lie = self
                .answer_412
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_ok();
            if lie {
                Err(StoreError::PreconditionFailed {
                    key: key.into(),
                    current: None,
                })
            } else {
                Ok(())
            }
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for LandedThen412 {
        fn backend(&self) -> &'static str {
            "landed-then-412"
        }
        async fn get(&self, key: &str, opts: crate::GetOptions) -> crate::Result<crate::GetResult> {
            self.inner.get(key, opts).await
        }
        async fn head(&self, key: &str) -> crate::Result<Option<ObjectMeta>> {
            self.inner.head(key).await
        }
        async fn put(
            &self,
            key: &str,
            body: crate::PutBody,
            opts: crate::PutOptions,
        ) -> crate::Result<ObjectMeta> {
            let meta = self.inner.put(key, body, opts).await?;
            self.lie(key)?;
            Ok(meta)
        }
        async fn delete(&self, key: &str, if_version: Option<Version>) -> crate::Result<()> {
            self.inner.delete(key, if_version).await
        }
        fn list(
            &self,
            prefix: &str,
            start_after: Option<&str>,
        ) -> crate::BoxStream<'static, crate::Result<ObjectMeta>> {
            self.inner.list(prefix, start_after)
        }
        async fn list_prefixes(&self, prefix: &str) -> crate::Result<Vec<String>> {
            self.inner.list_prefixes(prefix).await
        }
    }

    /// Acquiring (create and takeover) and heartbeating each land and answer
    /// 412: the lease is ours, and must be reported held, not lost.
    #[tokio::test]
    async fn a_landed_lease_write_answered_412_is_still_ours() {
        let key = "leases/compact.pb";
        let ttl = Duration::from_mins(1);

        let store = LandedThen412::new(1);
        let mut guard = try_acquire(store.clone() as DynStore, key, "a", "compact", ttl)
            .await
            .unwrap()
            .expect("our create landed: the lease is ours");
        store.answer_412.store(1, Ordering::SeqCst);
        guard.heartbeat(ttl).await.expect("our heartbeat landed");
        let (_, held) = get_message::<Lease>(store.as_ref(), key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((held.holder.as_str(), held.epoch), ("a", 1));
        guard.release().await.unwrap();
        assert!(
            get_message::<Lease>(store.as_ref(), key)
                .await
                .unwrap()
                .is_none()
        );

        // An expired lease taken over: the Update lands and answers 412.
        let expired = make_lease("old", "compact", UNIX_EPOCH, ttl, 7);
        store
            .inner
            .put_bytes(key, expired.encode_to_vec(), PutMode::Create)
            .await
            .unwrap();
        store.answer_412.store(1, Ordering::SeqCst);
        let guard = try_acquire(store.clone() as DynStore, key, "b", "compact", ttl)
            .await
            .unwrap()
            .expect("our takeover landed");
        assert_eq!(guard.epoch, 8);
    }

    /// A 412 from someone else's write is still a lost race.
    #[tokio::test]
    async fn a_lease_someone_else_holds_is_not_adopted() {
        let key = "leases/compact.pb";
        let ttl = Duration::from_mins(1);
        let store = dyn_store();
        let mut a = try_acquire(store.clone(), key, "a", "compact", ttl)
            .await
            .unwrap()
            .unwrap();
        assert!(
            try_acquire(store.clone(), key, "b", "compact", ttl)
                .await
                .unwrap()
                .is_none()
        );
        // b steals it once a's has expired; a's heartbeat must see it lost.
        let stolen = make_lease("b", "compact", SystemTime::now(), ttl, 99);
        let (meta, _) = get_message::<Lease>(store.as_ref(), key)
            .await
            .unwrap()
            .unwrap();
        store
            .put_bytes(key, stolen.encode_to_vec(), PutMode::Update(meta.version))
            .await
            .unwrap();
        assert!(matches!(a.heartbeat(ttl).await, Err(CoordError::LeaseLost)));
    }

    /// Heartbeat 1 lands, but its answer is lost: on the PUT itself, or on the read after a 412.
    /// Heartbeat 2 then meets heartbeat 1's lease, which is ours too.
    #[tokio::test]
    async fn a_heartbeat_after_an_unknown_one_keeps_the_lease() {
        let key = "leases/compact.pb";
        let ttl = Duration::from_mins(1);
        let lost_answer = FaultPlan {
            p_err_after: 1.0,
            ..Default::default()
        };
        let lost_read_back = FaultPlan {
            p_cas_fail_after: 1.0,
            after_cas_fault: Some(Box::new(FaultPlan {
                p_err_before: 1.0,
                ..Default::default()
            })),
            ..Default::default()
        };
        for plan in [lost_answer, lost_read_back] {
            let link = FaultStore::new(dyn_store(), "holder", 1);
            let mut guard = try_acquire(link.clone() as DynStore, key, "a", "compact", ttl)
                .await
                .unwrap()
                .unwrap();
            link.set(plan.clone());
            for _ in 0..2 {
                assert!(
                    matches!(guard.heartbeat(ttl).await, Err(CoordError::Store(_))),
                    "an unknown outcome is not a lost lease: {plan:?}"
                );
            }
            link.heal();
            guard
                .heartbeat(ttl)
                .await
                .unwrap_or_else(|e| panic!("the stored lease is ours: {e} ({plan:?})"));
            guard.heartbeat(ttl).await.expect("and it stays ours");
            // The guard has the stored version again, so the release frees the lease.
            guard.release().await.unwrap();
            assert!(
                get_message::<Lease>(link.inner().as_ref(), key)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    /// A 409 leaves the heartbeat in flight: it is not a lost lease, and the next one goes on from
    /// whichever write landed.
    #[tokio::test]
    async fn a_heartbeat_answered_409_keeps_the_lease() {
        let key = "leases/compact.pb";
        let ttl = Duration::from_mins(1);
        for lands in [true, false] {
            let link = FaultStore::new(dyn_store(), "holder", 1);
            let mut guard = try_acquire(link.clone() as DynStore, key, "a", "compact", ttl)
                .await
                .unwrap()
                .unwrap();
            link.set(FaultPlan {
                p_cas_conflict_late: 1.0,
                ..Default::default()
            });
            assert!(matches!(
                guard.heartbeat(ttl).await,
                Err(CoordError::Store(StoreError::Conflict { .. }))
            ));
            link.heal();
            if lands {
                // The held-back PUT is applied right after this read.
                link.get_bytes(key).await.unwrap();
            }
            guard.heartbeat(ttl).await.expect("the lease is ours");
            guard.release().await.unwrap();
        }
    }

    /// An unknown heartbeat must not make us adopt someone else's lease.
    #[tokio::test]
    async fn a_lease_taken_after_an_unknown_heartbeat_is_lost() {
        let key = "leases/compact.pb";
        let ttl = Duration::from_mins(1);
        let link = FaultStore::new(dyn_store(), "holder", 1);
        let mut guard = try_acquire(link.clone() as DynStore, key, "a", "compact", ttl)
            .await
            .unwrap()
            .unwrap();
        link.set(FaultPlan {
            p_err_after: 1.0,
            ..Default::default()
        });
        guard.heartbeat(ttl).await.unwrap_err();
        link.heal();

        let (meta, ours) = get_message::<Lease>(link.inner().as_ref(), key)
            .await
            .unwrap()
            .unwrap();
        // Same epoch as our next heartbeat: only the holder tells the two apart.
        let stolen = make_lease("b", "compact", SystemTime::now(), ttl, ours.epoch + 1);
        link.inner()
            .put_bytes(key, stolen.encode_to_vec(), PutMode::Update(meta.version))
            .await
            .unwrap();
        assert!(matches!(
            guard.heartbeat(ttl).await,
            Err(CoordError::LeaseLost)
        ));
        let (_, stored) = get_message::<Lease>(link.inner().as_ref(), key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored, stolen, "the other holder's lease is untouched");
    }

    /// End a guard with `release` or with a drop, which deletes the lease in its own task.
    async fn end(guard: LeaseGuard, by_drop: bool) {
        if !by_drop {
            guard.release().await.unwrap();
            return;
        }
        drop(guard);
        let runtime = tokio::runtime::Handle::current().metrics();
        while runtime.num_alive_tasks() > 0 {
            tokio::task::yield_now().await;
        }
    }

    /// A guard whose last heartbeat landed, but its answer was lost.
    async fn guard_with_an_unknown_heartbeat(key: &str) -> (Arc<FaultStore>, LeaseGuard) {
        let ttl = Duration::from_mins(1);
        let link = FaultStore::new(dyn_store(), "holder", 1);
        let mut guard = try_acquire(link.clone() as DynStore, key, "a", "compact", ttl)
            .await
            .unwrap()
            .unwrap();
        link.set(FaultPlan {
            p_err_after: 1.0,
            ..Default::default()
        });
        guard.heartbeat(ttl).await.unwrap_err();
        link.heal();
        (link, guard)
    }

    /// The stored lease is ours, so the next holder must not wait until it expires.
    #[tokio::test]
    async fn a_guard_that_ends_after_an_unknown_heartbeat_frees_the_lease() {
        let key = "leases/compact.pb";
        for by_drop in [false, true] {
            let (link, guard) = guard_with_an_unknown_heartbeat(key).await;
            end(guard, by_drop).await;
            let next = try_acquire(link.clone(), key, "b", "compact", Duration::from_mins(1));
            let next = next.await.unwrap();
            assert!(next.is_some(), "the lease stays (by_drop: {by_drop})");
        }
    }

    /// The end of a guard must not free the lease of the next holder.
    #[tokio::test]
    async fn a_guard_that_ends_after_an_unknown_heartbeat_keeps_the_lease_of_another() {
        let key = "leases/compact.pb";
        for by_drop in [false, true] {
            let (link, guard) = guard_with_an_unknown_heartbeat(key).await;
            let store = link.inner();
            let (meta, ours) = get_message::<Lease>(store.as_ref(), key)
                .await
                .unwrap()
                .unwrap();
            let stolen = Lease {
                holder: "b".into(),
                ..ours
            };
            store
                .put_bytes(key, stolen.encode_to_vec(), PutMode::Update(meta.version))
                .await
                .unwrap();
            end(guard, by_drop).await;
            let stored = get_message::<Lease>(store.as_ref(), key).await.unwrap();
            let stored = stored.map(|(_, lease)| lease);
            assert_eq!(stored, Some(stolen), "by_drop: {by_drop}");
        }
    }

    /// The next holder can also take the lease after the read that found it to be ours.
    #[tokio::test]
    async fn a_guard_that_ends_keeps_a_lease_taken_after_its_read() {
        let key = "leases/compact.pb";
        for by_drop in [false, true] {
            let (link, guard) = guard_with_an_unknown_heartbeat(key).await;
            let store = link.inner();
            let (meta, ours) = get_message::<Lease>(store.as_ref(), key)
                .await
                .unwrap()
                .unwrap();
            let stolen = Lease {
                holder: "b".into(),
                ..ours
            };
            // The link holds this PUT back and applies it right after the next read: the guard's.
            link.set(FaultPlan {
                p_cas_conflict_late: 1.0,
                ..Default::default()
            });
            link.put_bytes(key, stolen.encode_to_vec(), PutMode::Update(meta.version))
                .await
                .unwrap_err();
            link.heal();
            end(guard, by_drop).await;
            let stored = get_message::<Lease>(store.as_ref(), key).await.unwrap();
            let stored = stored.map(|(_, lease)| lease);
            assert_eq!(stored, Some(stolen), "by_drop: {by_drop}");
        }
    }

    #[tokio::test]
    async fn cas_update_convergence_64_incrementers() {
        const N: u32 = 64;

        let store = dyn_store();
        let key = "counter.pb";

        let mut handles = Vec::new();
        for i in 0..N {
            let s = store.clone();
            let k = key.to_string();
            handles.push(tokio::spawn(async move {
                let tag = format!("repo-{i}");
                cas_update::<RepoCatalog, _>(s.as_ref(), &k, 500, |current| {
                    let mut cat = current.cloned().unwrap_or_default();
                    cat.repos.push(tag.clone());
                    Ok(Some(cat))
                })
                .await
                .unwrap();
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        let (_, cat) = get_message::<RepoCatalog>(store.as_ref(), key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(cat.repos.len(), N as usize);
    }

    #[tokio::test]
    async fn cas_update_abort_returns_none() {
        let store = dyn_store();
        let key = "abort.pb";
        let res = cas_update::<RepoCatalog, _>(store.as_ref(), key, 10, |_| Ok(None))
            .await
            .unwrap();
        assert!(res.is_none());
        // object was never created
        assert!(store.get_bytes(key).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn lease_exclusivity_32_concurrent() {
        const N: u32 = 32;

        let store = dyn_store();
        let key = "leases/excl.pb";

        let mut handles = Vec::new();
        for i in 0..N {
            let s = store.clone();
            let k = key.to_string();
            handles.push(tokio::spawn(async move {
                let holder = format!("h{i}");
                try_acquire(s, &k, &holder, "test", Duration::from_mins(1)).await
            }));
        }
        let mut successes = 0;
        for h in handles {
            if h.await.unwrap().unwrap().is_some() {
                successes += 1;
            }
        }
        assert_eq!(successes, 1);
    }

    #[tokio::test]
    async fn lease_steal_after_expiry() {
        let store = dyn_store();
        let key = "leases/steal.pb";

        let g1 = try_acquire(store.clone(), key, "h1", "test", Duration::from_millis(50))
            .await
            .unwrap()
            .unwrap();
        // Wait past expiry + skew tolerance.
        tokio::time::sleep(LEASE_SKEW_TOLERANCE + Duration::from_millis(100)).await;

        let g2 = try_acquire(store.clone(), key, "h2", "test", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(g2.holder(), "h2");

        // h1's CAS should now fail.
        let mut g1 = g1;
        let res = g1.heartbeat(Duration::from_secs(30)).await;
        assert!(matches!(res, Err(CoordError::LeaseLost)));
    }

    #[tokio::test]
    async fn lease_heartbeat_keeps_it() {
        let store = dyn_store();
        let key = "leases/hb.pb";
        let ttl = Duration::from_millis(100);

        let g = try_acquire(store.clone(), key, "h1", "test", ttl)
            .await
            .unwrap()
            .unwrap();
        let g = Arc::new(Mutex::new(g));
        let handle = LeaseGuard::spawn_heartbeat(g.clone(), Duration::from_millis(20), ttl);

        // Wait well past the original ttl.
        tokio::time::sleep(Duration::from_millis(400)).await;

        // Lease should still be held.
        let res = try_acquire(store.clone(), key, "h2", "test", Duration::from_secs(30))
            .await
            .unwrap();
        assert!(res.is_none());

        // Stop heartbeat and release.
        {
            let guard = g.lock().await;
            guard.released.store(true, Ordering::SeqCst);
        }
        handle.await.unwrap();
        let guard = Arc::try_unwrap(g).ok().expect("single ref").into_inner();
        guard.release().await.unwrap();
    }

    #[tokio::test]
    async fn lease_release_frees_it() {
        let store = dyn_store();
        let key = "leases/rel.pb";

        let g = try_acquire(store.clone(), key, "h1", "test", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        g.release().await.unwrap();

        let g2 = try_acquire(store.clone(), key, "h2", "test", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(g2.holder(), "h2");
    }

    #[tokio::test]
    async fn lease_lost_after_external_steal() {
        let store = dyn_store();
        let key = "leases/lost.pb";
        let ttl = Duration::from_millis(50);

        let mut g1 = try_acquire(store.clone(), key, "h1", "test", ttl)
            .await
            .unwrap()
            .unwrap();
        // Wait for expiry + skew, then steal from outside.
        tokio::time::sleep(LEASE_SKEW_TOLERANCE + Duration::from_millis(100)).await;
        let _g2 = try_acquire(store.clone(), key, "h2", "test", Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();

        let res = g1.heartbeat(Duration::from_secs(30)).await;
        assert!(matches!(res, Err(CoordError::LeaseLost)));
    }

    #[tokio::test]
    async fn acquire_waits_then_succeeds() {
        let store = dyn_store();
        let key = "leases/acquire.pb";

        let g1 = try_acquire(store.clone(), key, "h1", "test", Duration::from_millis(50))
            .await
            .unwrap()
            .unwrap();
        // g1 holds with 50ms ttl + 2s skew tolerance ≈ 2050ms before stealable.
        // acquire with wait_up_to = 3s should eventually get it.
        let g2 = acquire(
            store.clone(),
            key,
            "h2",
            "test",
            Duration::from_secs(30),
            Duration::from_secs(3),
        )
        .await
        .unwrap()
        .expect("should acquire within 3s");
        assert_eq!(g2.holder(), "h2");
        // g1 is now stale; drop it (best-effort release will no-op on PreconditionFailed).
        drop(g1);
    }

    #[tokio::test]
    async fn acquire_times_out() {
        let store = dyn_store();
        let key = "leases/timeout.pb";

        let _g1 = try_acquire(store.clone(), key, "h1", "test", Duration::from_mins(1))
            .await
            .unwrap()
            .unwrap();
        let g2 = acquire(
            store.clone(),
            key,
            "h2",
            "test",
            Duration::from_secs(30),
            Duration::from_millis(200),
        )
        .await
        .unwrap();
        assert!(g2.is_none());
    }

    #[tokio::test]
    async fn get_message_if_changed_works() {
        let store = dyn_store();
        let key = "catalog.pb";

        // Absent => an error, and not "unchanged".
        let res =
            get_message_if_changed::<RepoCatalog>(store.as_ref(), key, &Version::new("0")).await;
        assert!(
            matches!(res, Err(CoordError::Store(StoreError::NotFound { .. }))),
            "{res:?}"
        );

        // Create.
        let (meta, _) = cas_update::<RepoCatalog, _>(store.as_ref(), key, 10, |current| {
            assert!(current.is_none());
            let mut c = RepoCatalog::default();
            c.repos.push("a".into());
            Ok(Some(c))
        })
        .await
        .unwrap()
        .unwrap();

        // Same version => None (unchanged).
        let res = get_message_if_changed::<RepoCatalog>(store.as_ref(), key, &meta.version)
            .await
            .unwrap();
        assert!(res.is_none());

        // Different version => Some.
        let res = get_message_if_changed::<RepoCatalog>(store.as_ref(), key, &Version::new("0"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(res.1.repos, vec!["a".to_string()]);
    }

    #[test]
    fn instance_id_is_stable() {
        let a = instance_id();
        let b = instance_id();
        assert_eq!(a, b);
        assert!(!a.is_empty());
    }
}
