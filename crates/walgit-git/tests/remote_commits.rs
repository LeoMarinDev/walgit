// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

//! `remote_commits` against the real `git-upload-pack`: a script in place of `ssh` starts
//! it for a bare repository on this machine.

mod common;

use std::collections::HashSet;
use std::fmt::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use common::{SourceRepo, oid, run_git};
use tempfile::TempDir;
use tokio::time::Instant;
use walgit_git::remote_access::{
    ACCESS_PREFIX, Credential, OpenRemote, RemoteAccess, RemoteError, RemoteUrl,
};
use walgit_git::remote_commits::{Contained, Exists, Finding, Question, Tested, test_commits};

/// Starts the command of the last argument, as the server side of `ssh` does. A real server does
/// not get the trace variables, so only the client can write the trace.
const SERVE: &str =
    "unset GIT_TRACE2_EVENT GIT_TRACE2_EVENT_NESTING\nfor last; do :; done\nsh -c \"$last\"\n";
const MAIN: Option<&str> = Some("refs/heads/main");
const BIG: u64 = 1 << 30;

fn script(dir: &Path, text: &str) -> PathBuf {
    let path = dir.join("client");
    let text = format!("#!/bin/sh\n[ \"$1\" = probe ] && exit 0\n{text}");
    std::fs::write(&path, text).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    // A child of another test can hold the file open for writing until its exec.
    while let Err(e) = std::process::Command::new(&path).arg("probe").status() {
        assert_eq!(e.kind(), std::io::ErrorKind::ExecutableFileBusy);
        std::thread::sleep(Duration::from_millis(5));
    }
    path
}

/// `main` has the commits `main[0]` to `main[5]` and the merge of `side`, which starts at
/// `main[1]`. `other` starts at `main[1]` too, and `alone` has its own root.
struct Fixture {
    src: SourceRepo,
    main: Vec<String>,
    side: String,
    other: String,
    alone: String,
    tip: String,
    remote: PathBuf,
    ssh: PathBuf,
    dir: TempDir,
}

impl Fixture {
    fn new(format: &str) -> Self {
        let src = SourceRepo::empty(format);
        let git = |args: &[&str]| run_git(&src.dir, args);
        let commit = |name: &str| src.commit_file(&format!("{name}.txt"), name, name);
        git(&["checkout", "-q", "-b", "main"]);
        let mut main: Vec<String> = ["m0", "m1", "m2"].map(commit).to_vec();
        git(&["checkout", "-q", "-b", "side", &main[1]]);
        let side = commit("s0");
        git(&["checkout", "-q", "-b", "other", &main[1]]);
        let other = commit("o0");
        git(&["checkout", "-q", "main"]);
        git(&["merge", "-q", "--no-ff", "-m", "merge", "side"]);
        main.extend(["m3", "m4", "m5"].map(commit));
        git(&["checkout", "-q", "--orphan", "alone"]);
        let alone = commit("a0");
        git(&["branch", "-q", "-D", "side"]);
        src.annotated_tag("v1", &main[4]);
        src.annotated_tag("again", "v1");
        src.annotated_tag("tree", &format!("{}^{{tree}}", main[4]));
        git(&["branch", "x/refs/heads/tail", &main[4]]);

        let dir = TempDir::new().unwrap();
        let remote = dir.path().join("remote.git");
        let (from, to) = (src.dir.to_str().unwrap(), remote.to_str().unwrap());
        run_git(dir.path(), &["clone", "-q", "--mirror", from, to]);
        run_git(&remote, &["config", "uploadpack.allowFilter", "true"]);
        Self {
            ssh: script(dir.path(), SERVE),
            tip: main[5].clone(),
            src,
            main,
            side,
            other,
            alone,
            remote,
            dir,
        }
    }

    fn serve_with(&mut self, text: &str) {
        self.ssh = script(self.dir.path(), text);
    }

    async fn access(&self) -> RemoteAccess {
        // Not a key. The script in place of `ssh` never reads it.
        let text = uuid::Uuid::new_v4().simple().to_string();
        let credential = Credential::SshKey {
            private_key: format!("-----BEGIN TEST KEY-----\n{text}\n-----END TEST KEY-----"),
            known_hosts: format!("localhost {text}\n"),
        };
        let url = format!("ssh://git@localhost:2222{}", self.remote.display());
        RemoteAccess::open(OpenRemote {
            url: &RemoteUrl::parse(&url).unwrap(),
            credential: &credential,
            private_hosts: &["localhost".to_owned()],
            parent: &self.dir.path().join("access"),
            git: Path::new("git"),
            ssh: &self.ssh,
            deadline: after(30),
        })
        .await
        .unwrap()
    }

    /// Each call ends with [`RemoteAccess::close`], and then no private directory exists.
    async fn try_ask(
        &self,
        questions: &[(&str, Option<&str>)],
        max_bytes: u64,
        seconds: u64,
    ) -> Result<Tested, RemoteError> {
        let access = self.access().await;
        let questions = questions.iter().map(|(sha, reference)| Question {
            sha: oid(sha),
            reference: reference.map(str::to_owned),
        });
        let questions: Vec<_> = questions.collect();
        let result = test_commits(&access, &questions, max_bytes, after(seconds)).await;
        access.close().await.unwrap();
        for entry in std::fs::read_dir(self.dir.path().join("access")).unwrap() {
            let name = entry.unwrap().file_name().into_string().unwrap();
            assert!(!name.starts_with(ACCESS_PREFIX), "{name}");
        }
        result
    }

    async fn ask(&self, questions: &[(&str, Option<&str>)]) -> Vec<Finding> {
        let tested = self.try_ask(questions, BIG, 30).await.unwrap();
        assert_eq!(tested.limit, None);
        assert!(tested.bytes > 0);
        assert_eq!(tested.findings.len(), questions.len());
        tested.findings
    }

    async fn ask_pairs(
        &self,
        questions: &[(&str, Option<&str>)],
    ) -> Vec<(Exists, Option<Contained>)> {
        let found = self.ask(questions).await;
        found.iter().map(|f| (f.exists, f.contained)).collect()
    }
}

fn after(seconds: u64) -> Instant {
    Instant::now() + Duration::from_secs(seconds)
}

const PRESENT: (Exists, Option<Contained>) = (Exists::Yes, Some(Contained::Yes));
const OUTSIDE: (Exists, Option<Contained>) = (Exists::Yes, Some(Contained::No));
const ABSENT: (Exists, Option<Contained>) = (Exists::No, Some(Contained::Unknown("commit_absent")));

/// An ID that no repository has.
fn absent_id(format: &str) -> String {
    "7".repeat(if format == "sha1" { 40 } else { 64 })
}

// T1, T2 and T3.
#[tokio::test]
async fn a_ref_contains_exactly_the_commits_of_its_history() {
    let f = Fixture::new("sha1");
    let questions = [
        (f.tip.as_str(), MAIN),
        (&f.main[0], MAIN),
        (&f.side, MAIN),
        (&f.other, MAIN),
        (&f.alone, MAIN),
        (&f.other, None),
    ];
    let found = f.ask_pairs(&questions).await;
    let no_ref = (Exists::Yes, None);
    assert_eq!(found, [PRESENT, PRESENT, PRESENT, OUTSIDE, OUTSIDE, no_ref]);

    let (old, new) = (f.main[1].as_str(), f.main[4].as_str());
    for pair in [[old, new], [new, old]] {
        let found = f.ask_pairs(&pair.map(|sha| (sha, MAIN))).await;
        assert_eq!(found, [PRESENT, PRESENT]);
    }
}

// T4.
#[tokio::test]
async fn only_the_id_of_a_present_commit_exists() {
    let f = Fixture::new("sha1");
    let tree = f.src.rev("main^{tree}");
    let blob = f.src.rev("main:m0.txt");
    let tag = f.src.rev("refs/tags/v1");
    let absent = absent_id("sha1");
    let ids = [&absent, &f.main[2], &tree, &blob, &tag];
    let found = f.ask_pairs(&ids.map(|sha| (sha.as_str(), MAIN))).await;
    assert_eq!(found, [ABSENT, PRESENT, ABSENT, ABSENT, ABSENT]);
}

// T5.
#[tokio::test]
async fn a_ref_counts_with_its_peeled_commit() {
    let f = Fixture::new("sha1");
    let old = f.main[1].as_str();
    let questions = [
        "refs/tags/v1",
        "refs/tags/again",
        "refs/tags/tree",
        "refs/heads/absent",
        "refs/heads/tail",
    ]
    .map(|name| (old, Some(name)));
    let found = f.ask(&questions).await;
    assert!(found.iter().all(|f| f.exists == Exists::Yes));
    let contained: Vec<_> = found.iter().map(|f| f.contained.unwrap()).collect();
    let expected = [
        Contained::Yes,
        Contained::Yes,
        Contained::Unknown("ref_not_commit"),
        Contained::RefAbsent,
        Contained::RefAbsent,
    ];
    assert_eq!(contained, expected);
    let commit = Some(oid(&f.main[4]));
    let tree = Some(oid(&f.src.rev(&format!("{}^{{tree}}", f.main[4]))));
    let commits: Vec<_> = found.iter().map(|f| f.ref_commit).collect();
    assert_eq!(commits, [commit, commit, tree, None, None]);
}

// T6. With one of the two settings, `git` denies a present commit with the text for an absent one.
#[tokio::test]
async fn protocol_0_never_proves_an_absent_commit() {
    let mut f = Fixture::new("sha1");
    f.serve_with(&format!("unset GIT_PROTOCOL\n{SERVE}"));
    let absent = absent_id("sha1");
    let refused = Exists::Unknown("refused_by_remote");
    let outside = (refused, Some(Contained::No));
    // `other` is not the tip of a ref, so the remote can refuse it.
    run_git(&f.remote, &["update-ref", "-d", "refs/heads/other"]);
    for key in [
        None,
        Some("allowTipSHA1InWant"),
        Some("allowReachableSHA1InWant"),
    ] {
        if let Some(key) = key {
            run_git(&f.remote, &["config", &format!("uploadpack.{key}"), "true"]);
        }
        let questions = [
            (f.main[1].as_str(), MAIN),
            (&f.other, MAIN),
            (&absent, MAIN),
        ];
        let found = f.ask_pairs(&questions).await;
        assert_eq!(found, [PRESENT, outside, outside], "{key:?}");
        let found = f
            .ask_pairs(&[(f.other.as_str(), None), (&absent, None)])
            .await;
        assert_eq!(found, [(refused, None); 2], "{key:?}");
    }
}

// T7.
#[tokio::test]
async fn a_shallow_remote_never_proves_that_a_ref_lacks_a_commit() {
    let mut f = Fixture::new("sha1");
    let shallow = f.dir.path().join("shallow.git");
    let from = format!("file://{}", f.remote.display());
    let to = shallow.to_str().unwrap();
    let args = [
        "clone",
        "-q",
        "--bare",
        "--depth=3",
        "--no-single-branch",
        &from,
        to,
    ];
    run_git(f.dir.path(), &args);
    run_git(&shallow, &["config", "uploadpack.allowFilter", "true"]);
    assert!(shallow.join("shallow").exists());
    f.remote = shallow;
    let questions = [
        (f.main[4].as_str(), MAIN),
        (&f.main[0], MAIN),
        (&f.other, MAIN),
        (&f.alone, MAIN),
    ];
    let found = f.ask_pairs(&questions).await;
    assert_eq!(found[0], PRESENT);
    let hidden = (Exists::Yes, Some(Contained::Unknown("shallow_remote")));
    assert_eq!(found[2..], [hidden, hidden]);
    // `main[0]` is in the present part of `other`, or it is absent.
    assert!([hidden, ABSENT].contains(&found[1]), "{:?}", found[1]);
}

// T8. The script holds the transfer after 16 MiB, so a fast machine cannot pass the limit.
#[tokio::test]
async fn the_size_limit_ends_the_work_and_proves_nothing() {
    let mut f = Fixture::new("sha1");
    let mut content = vec![0_u8; 24 << 20];
    let mut state = 1_u64;
    for byte in &mut content {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state.to_le_bytes()[3];
    }
    run_git(&f.src.dir, &["checkout", "-q", "main"]);
    std::fs::write(f.src.dir.join("large"), content).unwrap();
    let large = f.src.commit_all_at(1_900_000_000, "large");
    let to = f.remote.to_str().unwrap();
    run_git(&f.src.dir, &["push", "-q", to, "main"]);
    run_git(&f.remote, &["config", "uploadpack.allowFilter", "false"]);
    let hold = "| { head -c 16777216; [ \"$(head -c 1 | wc -c)\" -eq 0 ] || sleep 60; }";
    f.serve_with(&format!("for last; do :; done\nsh -c \"$last\" {hold}\n"));

    let limit = 4 << 20;
    let questions = [
        (large.as_str(), MAIN),
        (&f.main[0], Some("refs/heads/absent")),
    ];
    let tested = f.try_ask(&questions, limit, 30).await.unwrap();
    assert_eq!(tested.limit, Some("bytes"));
    assert!(tested.bytes > limit && tested.bytes < limit + (32 << 20));
    let first = tested.findings[0];
    assert_eq!(first.exists, Exists::Unknown("bytes"));
    assert_eq!(first.contained, Some(Contained::Unknown("bytes")));
    assert_eq!(first.ref_commit, Some(oid(&large)));
    assert_ne!(tested.findings[1].exists, Exists::No);
    assert_eq!(tested.findings[1].contained, Some(Contained::RefAbsent));
}

// T9.
#[tokio::test]
async fn the_answer_belongs_to_the_listed_commit_of_a_moving_ref() {
    let mut f = Fixture::new("sha1");
    let listed = f.dir.path().join("listed");
    let (mark, remote) = (listed.display(), f.remote.display());
    let first = &f.main[0];
    f.serve_with(&format!(
        "[ -e {mark} ] && git --git-dir={remote} update-ref refs/heads/main {first}\n\
         : > {mark}\n{SERVE}"
    ));
    let found = f.ask(&[(&f.main[4], MAIN), (&f.other, MAIN)]).await;
    assert_eq!(f.src.rev("main"), f.tip);
    let now = run_git(&f.remote, &["rev-parse", "refs/heads/main"]);
    assert_eq!(now.trim(), f.main[0]);
    assert_eq!(found[0].contained, Some(Contained::Yes));
    assert_eq!(found[1].contained, Some(Contained::No));
    let tip = Some(oid(&f.tip));
    assert!(found.iter().all(|found| found.ref_commit == tip));
}

// T10.
#[tokio::test]
async fn the_remote_learns_only_the_ids_of_the_request_and_of_its_list() {
    let mut f = Fixture::new("sha1");
    let input = f.dir.path().join("input");
    f.serve_with(&format!(
        "for last; do :; done\ntee -a {} | sh -c \"$last\"\n",
        input.display()
    ));
    let found = f.ask_pairs(&[(&f.main[2], MAIN), (&f.other, MAIN)]).await;
    assert_eq!(found, [PRESENT, OUTSIDE]);
    let input = std::fs::read(&input).unwrap();
    let input = String::from_utf8_lossy(&input);
    let ids = |word: &str| -> HashSet<String> {
        let parts = input.split(word).skip(1);
        parts.map(|part| part.chars().take(40).collect()).collect()
    };
    let known = HashSet::from([f.main[2].clone(), f.other.clone(), f.tip.clone()]);
    let asked = HashSet::from([f.main[2].clone(), f.other.clone()]);
    assert_eq!(ids("want "), known);
    assert_eq!(ids("have "), asked);
}

// T11.
#[tokio::test]
async fn an_id_of_the_other_hash_length_has_no_answer() {
    let f = Fixture::new("sha256");
    let (absent, short) = (absent_id("sha256"), absent_id("sha1"));
    let questions = [
        (f.main[1].as_str(), MAIN),
        (&f.other, MAIN),
        (&absent, MAIN),
        (&short, MAIN),
    ];
    let found = f.ask_pairs(&questions).await;
    let wrong = (
        Exists::Unknown("object_format"),
        Some(Contained::Unknown("object_format")),
    );
    assert_eq!(found, [PRESENT, OUTSIDE, ABSENT, wrong]);
}

// T12.
#[tokio::test]
async fn no_process_and_no_file_stays_after_a_time_limit() {
    let mut f = Fixture::new("sha1");
    let pid = f.dir.path().join("pid");
    f.serve_with(&format!(
        "sleep 300 &\necho $! > {0}.new\nmv {0}.new {0}\nwait\n",
        pid.display()
    ));
    let result = f.try_ask(&[(&f.tip, MAIN)], BIG, 1).await;
    assert_eq!(result.unwrap_err().code(), "limit_exceeded");
    let pid = std::fs::read_to_string(pid).unwrap();
    assert!(!Path::new("/proc").join(pid.trim()).exists());
}

// T14.
#[tokio::test]
async fn at_most_four_commands_run_at_the_same_time() {
    let mut f = Fixture::new("sha1");
    let (run, log) = (f.dir.path().join("run"), f.dir.path().join("log"));
    std::fs::create_dir(&run).unwrap();
    f.serve_with(&format!(
        "mkdir {0}/$$\nls {0} | wc -l >> {1}\nsleep 0.3\n{SERVE}rmdir {0}/$$\n",
        run.display(),
        log.display()
    ));
    let found = f.ask_pairs(&[(f.other.as_str(), MAIN); 12]).await;
    assert_eq!(found, [OUTSIDE; 12]);
    let log = std::fs::read_to_string(log).unwrap();
    let most = log
        .lines()
        .map(|n| n.trim().parse::<usize>().unwrap())
        .max();
    assert_eq!(most, Some(4));
}

/// The first `count` commits of a ref of the remote.
fn oldest(f: &Fixture, name: &str, count: usize) -> Vec<String> {
    let list = run_git(&f.remote, &["rev-list", "--reverse", name]);
    list.lines().take(count).map(str::to_owned).collect()
}

// One copy of this history has about 3 MB, so one copy for each entry exceeds the limit.
#[tokio::test]
async fn many_old_commits_of_one_ref_share_one_copy_of_its_history() {
    const LIMIT: u64 = 8 << 20;
    let f = Fixture::new("sha1");
    f.src.many_commits(&f.main[0]);
    let to = f.remote.to_str().unwrap();
    run_git(&f.src.dir, &["push", "-q", to, "refs/heads/many"]);
    let old = oldest(&f, "refs/heads/many", 12);
    for count in [3, 12] {
        let questions: Vec<_> = old[..count]
            .iter()
            .map(|sha| (sha.as_str(), Some("refs/heads/many")))
            .collect();
        let tested = f.try_ask(&questions, LIMIT, 30).await.unwrap();
        assert_eq!(tested.limit, None);
        assert!(tested.bytes < LIMIT, "{count}: {}", tested.bytes);
        let found = tested.findings.iter().map(|f| (f.exists, f.contained));
        assert!(found.eq(vec![PRESENT; count]), "{count}");
    }
}

/// A script for `git fast-import`: 3000 commits on `long`. Each tenth commit merges a side
/// branch that starts 15 commits before it.
fn merged_branches() -> String {
    let mut script = String::new();
    for n in 1..=3000 {
        let mut commit = |mark: usize, name: &str, parents: &str| {
            let head = format!("commit refs/heads/{name}\nmark :{mark}\n");
            script.push_str(&head);
            writeln!(script, "committer t <t@t> {n} +0000\ndata 0\n{parents}").unwrap();
        };
        let first = if n == 1 {
            String::new()
        } else {
            format!("from :{}\n", n - 1)
        };
        if n > 20 && n % 10 == 0 {
            commit(10_000 + n, "part", &format!("from :{}\n", n - 15));
            commit(n, "long", &format!("{first}merge :{}\n", 10_000 + n));
        } else {
            commit(n, "long", &first);
        }
    }
    script
}

// With the mark of the first fetch, the remote sends the history of each older side branch. The
// complete history has more than 500 kB, and the part after these commits has about 60 kB.
#[tokio::test]
async fn commits_near_the_tip_do_not_copy_the_older_side_branches() {
    let f = Fixture::new("sha1");
    let script = merged_branches();
    f.src
        .git_with_input(&["fast-import", "--quiet", "--force"], &script);
    let to = f.remote.to_str().unwrap();
    run_git(&f.src.dir, &["push", "-q", to, "refs/heads/long"]);
    let near = ["long~100", "long~99"].map(|name| f.src.rev(name));
    let questions = [0, 1].map(|n| (near[n].as_str(), Some("refs/heads/long")));
    let tested = f.try_ask(&questions, BIG, 30).await.unwrap();
    let found = tested.findings.iter().map(|f| (f.exists, f.contained));
    assert!(found.eq([PRESENT; 2]));
    assert!(tested.bytes < 300_000, "{}", tested.bytes);
}
