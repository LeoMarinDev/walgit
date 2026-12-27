//! In-process LRU caches for hot render paths.
//!
//! Caches are invalidated by manifest version (never serve stale refs).
//! Each cache exposes hit/miss counters via the `metrics` crate.
//!
//! **Justification for `moka`:** these caches need bounded, concurrent,
//! size-based LRU eviction. Implementing LRU eviction on `DashMap` requires a
//! secondary ordering structure and manual locking — error-prone and slower.
//! `moka::sync::Cache` provides thread-safe, size-bounded LRU out of the box
//! with excellent throughput (bucket-level locking, no global lock on hot
//! path). `DashMap` remains the right choice for unbounded lookup tables
//! (e.g. `RepoSemaphores`); bounded LRU is moka's domain.

use moka::sync::Cache;
use walgit_git::LsRefsLine;
use walgit_store::Version;

// ---------------------------------------------------------------------------
// Ref advertisement cache
// ---------------------------------------------------------------------------

/// Cache key for a ref advertisement. The complete ls-refs request variant is
/// part of the key: prefix hashes alone could collide and serve one request's
/// filtered result to another request.
#[derive(Clone, PartialEq, Eq, Hash)]
struct RefAdvertKey {
    repo: String,
    version: String,
    variant: u8,
    prefixes: Vec<String>,
    symrefs: bool,
    peel: bool,
    unborn: bool,
}

fn v0_key(repo: &str, version: Option<&Version>, service: walgit_git::Service) -> RefAdvertKey {
    RefAdvertKey {
        repo: repo.to_string(),
        version: version.map(|v| v.as_str().to_string()).unwrap_or_default(),
        variant: match service {
            walgit_git::Service::UploadPack => 0,
            walgit_git::Service::ReceivePack => 1,
        },
        prefixes: Vec::new(),
        symrefs: false,
        peel: false,
        unborn: false,
    }
}

fn v2_key(repo: &str, version: Option<&Version>, args: &walgit_git::LsRefsArgs) -> RefAdvertKey {
    RefAdvertKey {
        repo: repo.to_string(),
        version: version.map(|v| v.as_str().to_string()).unwrap_or_default(),
        variant: 2,
        prefixes: args.ref_prefixes.clone(),
        symrefs: args.symrefs,
        peel: args.peel,
        unborn: args.unborn,
    }
}

/// The largest entry of the ls-refs cache: the prefixes in its key and the lines in its value.
/// 256 entries thus use at most about 64 MiB. A larger answer costs no request to the object
/// store, because the refs are in memory.
const MAX_LS_REFS_ENTRY: usize = 256 * 1024;

/// The memory of the prefixes and the lines of one entry.
fn ls_refs_entry_bytes(args: &walgit_git::LsRefsArgs, lines: &[LsRefsLine]) -> usize {
    let prefixes: usize = args
        .ref_prefixes
        .iter()
        .map(|p| size_of::<String>() + p.len())
        .sum();
    let lines: usize = lines
        .iter()
        .map(|l| {
            size_of::<LsRefsLine>()
                + l.name.len()
                + l.oid.len()
                + l.peeled.len()
                + l.symref_target.as_ref().map_or(0, String::len)
        })
        .sum();
    prefixes + lines
}

/// The largest v0 advertisement in the cache. 256 entries thus use at most about 64 MiB.
/// A larger answer costs no request to the object store, because the refs are in memory.
const MAX_V0_ENTRY: usize = 256 * 1024;

/// Cache for rendered v0 ref advertisements.
/// Keyed by (repo, `manifest_version`, service).
#[derive(Clone)]
pub struct RefAdvertCache {
    v0: Cache<RefAdvertKey, Vec<u8>>,
    v2_ls_refs: Cache<RefAdvertKey, Vec<LsRefsLine>>,
}

impl RefAdvertCache {
    pub fn new(max_entries: usize) -> Self {
        let v0 = Cache::builder().max_capacity(max_entries as u64).build();
        let v2_ls_refs = Cache::builder().max_capacity(max_entries as u64).build();
        Self { v0, v2_ls_refs }
    }

    /// Get a cached v0 advertisement.
    pub fn get_v0(
        &self,
        repo: &str,
        version: Option<&Version>,
        service: walgit_git::Service,
    ) -> Option<Vec<u8>> {
        let key = v0_key(repo, version, service);
        if let Some(val) = self.v0.get(&key) {
            metrics::counter!("walgit_cache_ref_advert_hit").increment(1);
            Some(val)
        } else {
            metrics::counter!("walgit_cache_ref_advert_miss").increment(1);
            None
        }
    }

    /// Insert a v0 advertisement into the cache, if it is not too large.
    pub fn insert_v0(
        &self,
        repo: &str,
        version: Option<&Version>,
        service: walgit_git::Service,
        buf: &[u8],
    ) {
        if buf.len() <= MAX_V0_ENTRY {
            self.v0.insert(v0_key(repo, version, service), buf.to_vec());
        }
    }

    /// Get cached v2 ls-refs lines.
    pub fn get_v2_ls_refs(
        &self,
        repo: &str,
        version: Option<&Version>,
        args: &walgit_git::LsRefsArgs,
    ) -> Option<Vec<LsRefsLine>> {
        let val = if ls_refs_entry_bytes(args, &[]) > MAX_LS_REFS_ENTRY {
            // The cache has no such entry. The lookup would copy all prefixes.
            None
        } else {
            self.v2_ls_refs.get(&v2_key(repo, version, args))
        };
        if val.is_some() {
            metrics::counter!("walgit_cache_ls_refs_hit").increment(1);
        } else {
            metrics::counter!("walgit_cache_ls_refs_miss").increment(1);
        }
        val
    }

    /// Insert v2 ls-refs lines into the cache, if the entry is not too large.
    pub fn insert_v2_ls_refs(
        &self,
        repo: &str,
        version: Option<&Version>,
        args: &walgit_git::LsRefsArgs,
        lines: &[LsRefsLine],
    ) {
        if ls_refs_entry_bytes(args, lines) <= MAX_LS_REFS_ENTRY {
            self.v2_ls_refs
                .insert(v2_key(repo, version, args), lines.to_vec());
        }
    }
}

// ---------------------------------------------------------------------------
// Ref index (web API): exact-name lookups + name-sorted namespaces
// ---------------------------------------------------------------------------

/// The refs of one repository for one web API request. It is a view of the sorted refs that
/// the repository keeps in memory, and it copies no ref.
pub struct RefIndex {
    snap: std::sync::Arc<walgit_git::RefSnapshotData>,
}

impl RefIndex {
    pub fn new(snap: std::sync::Arc<walgit_git::RefSnapshotData>) -> Self {
        Self { snap }
    }

    fn get(&self, name: &str) -> Option<&walgit_git::Ref> {
        let refs = &self.snap.refs;
        let i = refs.binary_search_by(|r| r.name.as_str().cmp(name)).ok()?;
        refs.get(i)
    }

    /// All refs below `prefix`, sorted by name.
    fn below(&self, prefix: &str) -> &[walgit_git::Ref] {
        let refs = self.snap.refs.as_slice();
        let (_, tail) = refs.split_at(refs.partition_point(|r| r.name.as_str() < prefix));
        let (range, _) = tail.split_at(tail.partition_point(|r| r.name.starts_with(prefix)));
        range
    }

    /// All branches, sorted by name. [`short_ref`] gives the short name and the commit.
    pub fn branches(&self) -> &[walgit_git::Ref] {
        self.below("refs/heads/")
    }

    /// All tags, sorted by name. [`short_ref`] gives the short name and the commit.
    pub fn tags(&self) -> &[walgit_git::Ref] {
        self.below("refs/tags/")
    }

    /// Default branch (short name, sha) if HEAD points at an existing branch.
    pub fn head(&self) -> Option<(String, String)> {
        let short = self.snap.head_target.strip_prefix("refs/heads/")?;
        let head = self.get(&self.snap.head_target)?;
        Some((short.to_string(), head.oid.clone()))
    }

    /// Commit sha for a short branch name.
    pub fn branch(&self, short: &str) -> Option<&str> {
        self.get(&format!("refs/heads/{short}"))
            .map(|r| short_ref(r).1)
    }

    /// Peeled commit sha for a short tag name.
    pub fn tag(&self, short: &str) -> Option<&str> {
        self.get(&format!("refs/tags/{short}"))
            .map(|r| short_ref(r).1)
    }
}

/// The short name and the commit of a branch or a tag. An annotated tag gives its peeled ID.
pub fn short_ref(r: &walgit_git::Ref) -> (&str, &str) {
    if let Some(name) = r.name.strip_prefix("refs/tags/") {
        let id = if r.peeled.is_empty() {
            &r.oid
        } else {
            &r.peeled
        };
        return (name, id.as_str());
    }
    let name = r.name.strip_prefix("refs/heads/").unwrap_or(&r.name);
    (name, r.oid.as_str())
}

// ---------------------------------------------------------------------------
// ServerCaches — aggregate held by AppState
// ---------------------------------------------------------------------------

/// All in-process caches for the server, held by `AppState`.
#[derive(Clone)]
pub struct ServerCaches {
    pub ref_advert: RefAdvertCache,
    /// Rendered sha-addressed web API JSON (immutable): key = repo\0kind\0sha\0path.
    pub api_immutable: Cache<String, bytes::Bytes>,
}

impl ServerCaches {
    pub fn new(cfg: &walgit_config::Config) -> Self {
        Self {
            ref_advert: RefAdvertCache::new(cfg.cache.ref_advert_entries),
            api_immutable: Cache::builder()
                .max_capacity(64 * 1024 * 1024)
                .weigher(|k: &String, v: &bytes::Bytes| {
                    (k.len() + v.len()).min(u32::MAX as usize) as u32
                })
                .build(),
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt::Write;

    fn make_args(prefixes: &[&str]) -> walgit_git::LsRefsArgs {
        walgit_git::LsRefsArgs {
            ref_prefixes: prefixes
                .iter()
                .map(std::string::ToString::to_string)
                .collect(),
            symrefs: false,
            peel: true,
            unborn: false,
        }
    }

    #[test]
    fn ref_advert_cache_hit_miss() {
        let cache = RefAdvertCache::new(16);
        let version = Version::new("v1");

        assert!(
            cache
                .get_v0(
                    "acme/monorepo",
                    Some(&version),
                    walgit_git::Service::UploadPack
                )
                .is_none()
        );

        cache.insert_v0(
            "acme/monorepo",
            Some(&version),
            walgit_git::Service::UploadPack,
            b"advert",
        );

        assert_eq!(
            cache.get_v0(
                "acme/monorepo",
                Some(&version),
                walgit_git::Service::UploadPack
            ),
            Some(b"advert".to_vec())
        );
    }

    #[test]
    fn ref_advert_cache_invalidated_by_version() {
        let cache = RefAdvertCache::new(16);
        let v1 = Version::new("v1");
        let v2 = Version::new("v2");

        cache.insert_v0(
            "acme/monorepo",
            Some(&v1),
            walgit_git::Service::UploadPack,
            b"old",
        );

        // Different version → miss (stale ref advert not served).
        assert!(
            cache
                .get_v0("acme/monorepo", Some(&v2), walgit_git::Service::UploadPack)
                .is_none()
        );

        // Same version → hit.
        assert_eq!(
            cache.get_v0("acme/monorepo", Some(&v1), walgit_git::Service::UploadPack),
            Some(b"old".to_vec())
        );
    }

    #[test]
    fn v0_cache_keeps_an_entry_up_to_the_limit() {
        let version = Version::new("v1");
        let service = walgit_git::Service::ReceivePack;
        for (size, expected) in [(MAX_V0_ENTRY, true), (MAX_V0_ENTRY + 1, false)] {
            let cache = RefAdvertCache::new(16);
            let answer = vec![b'x'; size];
            cache.insert_v0("t/r", Some(&version), service, &answer);
            cache.v0.run_pending_tasks();
            assert_eq!(cache.v0.entry_count() == 1, expected, "{size} bytes");
            let found = cache.get_v0("t/r", Some(&version), service);
            assert!(found == expected.then_some(answer), "{size} bytes");
        }
    }

    #[test]
    fn ref_index_is_a_view_of_the_sorted_refs() {
        let refs = [
            ("refs/heads-old/x", "1", ""),
            ("refs/heads/a-b", "2", ""),
            ("refs/heads/a/b", "3", "x"),
            ("refs/heads/main", "4", ""),
            ("refs/heads0", "5", ""),
            ("refs/notes/x", "6", ""),
            ("refs/tags/v1", "7", "8"),
            ("refs/tags/v2", "9", ""),
        ]
        .map(|(name, oid, peeled)| walgit_git::Ref {
            name: name.into(),
            oid: oid.into(),
            peeled: peeled.into(),
        });
        let snap = std::sync::Arc::new(walgit_git::RefSnapshotData {
            refs: refs.to_vec(),
            head_target: "refs/heads/main".into(),
        });
        let index = RefIndex::new(snap.clone());

        let branches: Vec<_> = index.branches().iter().map(short_ref).collect();
        assert_eq!(branches, [("a-b", "2"), ("a/b", "3"), ("main", "4")]);
        let tags: Vec<_> = index.tags().iter().map(short_ref).collect();
        assert_eq!(tags, [("v1", "8"), ("v2", "9")]);
        let in_memory = snap.refs[1..4].as_ptr_range();
        assert_eq!(index.branches().as_ptr_range(), in_memory, "a copy");

        assert_eq!(index.head(), Some(("main".into(), "4".into())));
        assert_eq!(index.branch("a/b"), Some("3"));
        assert_eq!(index.branch("a"), None);
        assert_eq!(index.tag("v1"), Some("8"));
        assert_eq!(index.tag("main"), None);

        // HEAD has a target that does not exist.
        let empty = RefIndex::new(std::sync::Arc::new(walgit_git::RefSnapshotData {
            refs: Vec::new(),
            head_target: "refs/heads/main".into(),
        }));
        assert_eq!(empty.head(), None);
        assert!(empty.branches().is_empty());
    }

    #[test]
    fn ls_refs_cache_different_prefixes() {
        let cache = RefAdvertCache::new(16);
        let version = Version::new("v1");
        let args1 = make_args(&["refs/heads/"]);
        let args2 = make_args(&["refs/tags/"]);

        let lines1 = vec![LsRefsLine {
            name: "refs/heads/main".into(),
            oid: "abc".into(),
            peeled: String::new(),
            symref_target: None,
        }];
        let lines2 = vec![LsRefsLine {
            name: "refs/tags/v1".into(),
            oid: "def".into(),
            peeled: String::new(),
            symref_target: None,
        }];

        cache.insert_v2_ls_refs("acme/monorepo", Some(&version), &args1, &lines1);
        cache.insert_v2_ls_refs("acme/monorepo", Some(&version), &args2, &lines2);

        assert_eq!(
            cache.get_v2_ls_refs("acme/monorepo", Some(&version), &args1),
            Some(lines1)
        );
        assert_eq!(
            cache.get_v2_ls_refs("acme/monorepo", Some(&version), &args2),
            Some(lines2)
        );
    }

    /// Stores one entry, and tells if the cache keeps it.
    fn kept(args: &walgit_git::LsRefsArgs, lines: &[LsRefsLine]) -> bool {
        let cache = RefAdvertCache::new(16);
        let version = Version::new("v1");
        cache.insert_v2_ls_refs("t/r", Some(&version), args, lines);
        cache.v2_ls_refs.run_pending_tasks();
        let found = cache.get_v2_ls_refs("t/r", Some(&version), args);
        // A lookup that finds nothing must not hide a stored entry.
        let stored = cache.v2_ls_refs.entry_count() == 1;
        assert_eq!(found.is_some(), stored);
        if let Some(found) = found {
            assert_eq!(found, lines);
        }
        stored
    }

    #[test]
    fn ls_refs_cache_keeps_an_entry_up_to_the_limit() {
        let fixed = size_of::<String>() + size_of::<LsRefsLine>();
        // The prefix, the name, the ID, the peeled ID and the symref target.
        for part in 0..5 {
            for (size, expected) in [(MAX_LS_REFS_ENTRY, true), (MAX_LS_REFS_ENTRY + 1, false)] {
                let mut texts = <[String; 5]>::default();
                texts[part] = "x".repeat(size - fixed);
                let [prefix, name, oid, peeled, target] = texts;
                let line = LsRefsLine {
                    name,
                    oid,
                    peeled,
                    symref_target: Some(target),
                };
                let args = make_args(&[prefix.as_str()]);
                assert_eq!(kept(&args, &[line]), expected, "part {part}, {size} bytes");
            }
        }

        // A key that has the complete limit, with an empty answer.
        let prefix = "x".repeat(MAX_LS_REFS_ENTRY - size_of::<String>());
        assert!(kept(&make_args(&[prefix.as_str()]), &[]));
    }

    #[test]
    fn ls_refs_cache_counts_short_prefixes_and_lines() {
        let prefixes = MAX_LS_REFS_ENTRY / (size_of::<String>() + 1);
        let lines = MAX_LS_REFS_ENTRY / size_of::<LsRefsLine>();
        let line = LsRefsLine {
            name: String::new(),
            oid: String::new(),
            peeled: String::new(),
            symref_target: None,
        };
        for (more, expected) in [(0, true), (1, false)] {
            let args = make_args(&vec!["r"; prefixes + more]);
            assert_eq!(kept(&args, &[]), expected, "{more} more prefixes");
            let answer = vec![line.clone(); lines + more];
            assert_eq!(
                kept(&make_args(&[]), &answer),
                expected,
                "{more} more lines"
            );
        }
    }

    #[test]
    fn cache_eviction_by_size() {
        let cache = RefAdvertCache::new(2);
        let v = Version::new("v1");

        // Insert 3 entries with capacity 2 — the oldest should be evicted.
        cache.insert_v0("repo1", Some(&v), walgit_git::Service::UploadPack, b"1");
        cache.insert_v0("repo2", Some(&v), walgit_git::Service::UploadPack, b"2");
        cache.insert_v0("repo3", Some(&v), walgit_git::Service::UploadPack, b"3");

        // repo1 should have been evicted (LRU).
        // Note: moka may not evict immediately; run all pending tasks.
        cache.v0.run_pending_tasks();

        // At most 2 entries should be present.
        let count = cache.v0.entry_count();
        assert!(
            count <= 2,
            "cache should have at most 2 entries, got {count}"
        );
    }

    /// Benchmark: the time to render an advertisement that is too large for the cache,
    /// for a 50k-ref repo. Run with: cargo test -p walgit-server `bench_ref_advert` -- --nocapture --ignored
    #[test]
    #[ignore = "requires git binary and takes ~10s"]
    fn bench_ref_advert_50k_refs() {
        use std::process::Command;
        use std::time::Instant;
        use walgit_git::{LocalRepo, ObjectFormat, RepoId, Service};

        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();

        // Create a bare repo.
        let id = RepoId::new("bench", "big").unwrap();
        let repo = LocalRepo::init(root, &id, ObjectFormat::Sha1).unwrap();

        // Create an initial commit.
        let repo_path = repo.path();

        // Create an empty tree.
        let empty_tree = Command::new("git")
            .args(["mktree"])
            .current_dir(repo_path)
            .output()
            .unwrap();
        let tree_oid = String::from_utf8_lossy(&empty_tree.stdout)
            .trim()
            .to_string();

        // Create a commit object via commit-tree.
        let commit_result = Command::new("git")
            .args(["commit-tree", &tree_oid, "-m", "initial"])
            .env("GIT_AUTHOR_NAME", "Test")
            .env("GIT_AUTHOR_EMAIL", "test@test.com")
            .env("GIT_COMMITTER_NAME", "Test")
            .env("GIT_COMMITTER_EMAIL", "test@test.com")
            .current_dir(repo_path)
            .output()
            .unwrap();
        assert!(
            commit_result.status.success(),
            "commit-tree failed: {}",
            String::from_utf8_lossy(&commit_result.stderr)
        );
        let commit_oid = String::from_utf8_lossy(&commit_result.stdout)
            .trim()
            .to_string();

        // Create 50k refs.
        let mut ref_input = String::with_capacity(50_000 * 60);
        for i in 0..50_000u32 {
            writeln!(ref_input, "update refs/heads/b{i} {commit_oid}").unwrap();
        }
        Command::new("git")
            .args(["update-ref", "--stdin"])
            .current_dir(repo_path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .and_then(|mut c| {
                use std::io::Write;
                c.stdin.as_mut().unwrap().write_all(ref_input.as_bytes())?;
                c.wait_with_output()
            })
            .unwrap();

        repo.refresh().unwrap();

        let cache = RefAdvertCache::new(16);
        let version = Version::new("v1");

        // The answer is above the limit, so each request renders it. The first render also
        // parses the refs.
        for run in 1..=2 {
            let start = Instant::now();
            let mut buf = Vec::new();
            repo.advertise_refs_v0(Service::UploadPack, &mut buf, None)
                .unwrap();
            let elapsed = start.elapsed();
            println!("50k refs, render {run}: {} bytes in {elapsed:?}", buf.len());
            cache.insert_v0("bench/big", Some(&version), Service::UploadPack, &buf);
            assert!(
                cache
                    .get_v0("bench/big", Some(&version), Service::UploadPack)
                    .is_none()
            );
        }
    }
}
