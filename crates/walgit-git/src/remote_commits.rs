//! Test of commits at a remote: does the remote have a commit, and does a ref of the
//! remote contain it (D77)?
//!
//! A "no" needs a proof, and each other case is `Unknown` with a constant reason. All files
//! are in the private directory of the [`RemoteAccess`].

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Mutex, MutexGuard, PoisonError};

use futures::stream::{self, StreamExt as _, TryStreamExt as _};
use gix_hash::{Kind, ObjectId};
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader};
use tokio::process::Command;
use tokio::time::Instant;

use crate::content_fetch::{
    FETCH_OPTIONS, MAX_FETCH_OUTPUT, WATCH_INTERVAL, fetch_config, size_below,
};
use crate::remote_access::{
    Failure, Fetched, Limit, MAX_REF_OUTPUT, RemoteAccess, RemoteCommand, RemoteError, base_command,
};
use crate::stop::task_failed;

/// `git` commands of one call at the same time.
const MAX_PROCESSES: usize = 4;
/// Open questions of one ref that [`Test::ask_near`] can take. It copies the history from the
/// commit to the ref for each question, and [`Test::ask_history`] copies one history for all.
const MAX_NEAR: usize = 2;

const TIME: &str = "time";
const BYTES: &str = "bytes";
const REFUSED_BY_REMOTE: &str = "refused_by_remote";
const OBJECT_FORMAT: &str = "object_format";
const COMMIT_ABSENT: &str = "commit_absent";
const REF_NOT_COMMIT: &str = "ref_not_commit";
const SHALLOW_REMOTE: &str = "shallow_remote";

pub struct Question {
    pub sha: ObjectId,
    /// Full name of a ref, which [`validate_ref_name`](crate::validate_ref_name) accepts.
    pub reference: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exists {
    Yes,
    /// The remote denies the ID, or the ID is not the ID of a commit.
    No,
    Unknown(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Contained {
    Yes,
    /// The complete history of the ref does not have the commit.
    No,
    RefAbsent,
    Unknown(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Finding {
    pub exists: Exists,
    /// None without a ref in the question.
    pub contained: Option<Contained>,
    /// The peeled ID of the ref in the list of the remote.
    pub ref_commit: Option<ObjectId>,
}

#[derive(Debug)]
pub struct Tested {
    /// In the sequence of the questions.
    pub findings: Vec<Finding>,
    /// Size of the private files at the last look.
    pub bytes: u64,
    /// The limit that ended the work.
    pub limit: Option<&'static str>,
}

/// An error only if there is no result at all, or after a local failure. A limit after the
/// list of the refs leaves each proven result. Call [`RemoteAccess::close`] after it.
pub async fn test_commits(
    access: &RemoteAccess,
    questions: &[Question],
    max_bytes: u64,
    deadline: Instant,
) -> Result<Tested, RemoteError> {
    let list = ask_refs(access, questions, deadline).await?;
    let root = access.dir().join("commits");
    tokio::fs::create_dir(&root).await?;
    let test = Test {
        access,
        questions,
        rows: Mutex::new(questions.iter().map(|q| first_row(q, &list)).collect()),
        root,
        deadline,
    };
    let end = tokio::select! {
        biased;
        end = test.limit_reached(max_bytes) => Err(end?),
        result = test.run() => result.map_err(End::from),
    };
    let limit = match end {
        Ok(()) => None,
        Err(End::Limit(reason)) => Some(reason),
        Err(End::Error(e)) => return Err(e),
    };
    let bytes = test.size().await?;
    // Each question has a result after a normal end.
    let open = limit.unwrap_or(Failure::Other.code());
    let rows = test.rows().clone();
    let finding = |(row, question): (&Row, &Question)| Finding {
        exists: row.exists.unwrap_or(Exists::Unknown(open)),
        contained: question
            .reference
            .as_ref()
            .map(|_| row.contained.unwrap_or(Contained::Unknown(open))),
        ref_commit: row.reference.map(|ids| ids.commit),
    };
    Ok(Tested {
        findings: rows.iter().zip(questions).map(finding).collect(),
        bytes,
        limit,
    })
}

/// Why the work ended before its normal end.
enum End {
    Limit(&'static str),
    Error(RemoteError),
}

impl From<RemoteError> for End {
    fn from(e: RemoteError) -> Self {
        match e {
            RemoteError::Limit(Limit::Time) => End::Limit(TIME),
            RemoteError::Limit(_) => End::Limit(BYTES),
            e => End::Error(e),
        }
    }
}

// ---------------------------------------------------------------------------
// The refs of the remote
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RefIds {
    /// The ID in the list. For an annotated tag, it is the ID of the tag object.
    id: ObjectId,
    /// The peeled ID.
    commit: ObjectId,
}

#[derive(Debug, Default)]
struct RefList {
    /// None if the remote named no ID.
    format: Option<Kind>,
    refs: HashMap<String, RefIds>,
}

/// Asks only for `HEAD` and the refs of the questions, in one contact.
async fn ask_refs(
    access: &RemoteAccess,
    questions: &[Question],
    deadline: Instant,
) -> Result<RefList, RemoteError> {
    let names: BTreeSet<&str> = questions
        .iter()
        .filter_map(|question| question.reference.as_deref())
        .collect();
    let peeled: Vec<String> = names.iter().map(|name| format!("{name}^{{}}")).collect();
    let mut args = vec!["ls-remote", "--symref", "--", access.url().as_str(), "HEAD"];
    args.extend(&names);
    args.extend(peeled.iter().map(String::as_str));
    let command = RemoteCommand {
        args: &args,
        config: &[],
        stdin: None,
        max_stdout: MAX_REF_OUTPUT,
        deadline,
    };
    read_list(&access.run(command).await?, &names)
}

/// A pattern of `git ls-remote` also matches the end of a longer name, so each name counts
/// only if it is equal.
fn read_list(out: &[u8], names: &BTreeSet<&str>) -> Result<RefList, RemoteError> {
    const INVALID: RemoteError = RemoteError::Failed(Failure::Protocol);
    let mut list = RefList::default();
    for line in out.split(|b| *b == b'\n').filter(|line| !line.is_empty()) {
        if line.starts_with(b"ref: ") {
            continue;
        }
        let tab = line.iter().position(|b| *b == b'\t').ok_or(INVALID)?;
        let (id, name) = line.split_at(tab);
        let id = ObjectId::from_hex(id).map_err(|_| INVALID)?;
        if id.is_null() || *list.format.get_or_insert(id.kind()) != id.kind() {
            return Err(INVALID);
        }
        let Ok(name) = std::str::from_utf8(name.strip_prefix(b"\t").unwrap_or(name)) else {
            continue;
        };
        if let Some(tag) = name.strip_suffix("^{}") {
            if let Some(ids) = list.refs.get_mut(tag) {
                ids.commit = id;
            }
        } else if names.contains(name) {
            list.refs.insert(name.to_owned(), RefIds { id, commit: id });
        }
    }
    Ok(list)
}

// ---------------------------------------------------------------------------
// The proof
// ---------------------------------------------------------------------------

/// None is an open question.
#[derive(Clone, Copy)]
struct Row {
    exists: Option<Exists>,
    contained: Option<Contained>,
    reference: Option<RefIds>,
}

fn first_row(question: &Question, list: &RefList) -> Row {
    let name = question.reference.as_ref();
    let reference = name.and_then(|name| list.refs.get(name)).copied();
    if list
        .format
        .is_some_and(|format| format != question.sha.kind())
    {
        return Row {
            exists: Some(Exists::Unknown(OBJECT_FORMAT)),
            contained: Some(Contained::Unknown(OBJECT_FORMAT)),
            reference,
        };
    }
    Row {
        exists: None,
        contained: reference.is_none().then_some(Contained::RefAbsent),
        reference,
    }
}

struct Test<'a> {
    access: &'a RemoteAccess,
    questions: &'a [Question],
    rows: Mutex<Vec<Row>>,
    root: PathBuf,
    deadline: Instant,
}

impl Test<'_> {
    fn rows(&self) -> MutexGuard<'_, Vec<Row>> {
        self.rows.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set(&self, index: usize, change: impl FnOnce(&mut Row)) {
        if let Some(row) = self.rows().get_mut(index) {
            change(row);
        }
    }

    /// Sets `contained` only if it is open: an absent ref stays absent.
    fn close_contained(&self, index: usize, contained: Contained) {
        self.set(index, |row| {
            row.contained.get_or_insert(contained);
        });
    }

    async fn size(&self) -> Result<u64, RemoteError> {
        let root = self.root.clone();
        let size = tokio::task::spawn_blocking(move || size_below(&root))
            .await
            .map_err(task_failed)?;
        Ok(size?)
    }

    /// `git` has no limit for the size of a fetch, so this looks at the files.
    async fn limit_reached(&self, max_bytes: u64) -> Result<End, RemoteError> {
        loop {
            if Instant::now() >= self.deadline {
                return Ok(End::Limit(TIME));
            }
            if self.size().await? > max_bytes {
                return Ok(End::Limit(BYTES));
            }
            let next = Instant::now() + WATCH_INTERVAL;
            tokio::time::sleep_until(next.min(self.deadline)).await;
        }
    }

    /// All cheap proofs come first, so a limit leaves the most results.
    async fn run(&self) -> Result<(), RemoteError> {
        let open: Vec<_> = self.open(|row| row.exists.is_none());
        let work: Vec<_> = open.iter().map(|(i, _)| self.ask_commit(*i)).collect();
        at_most_4(work).await?;

        let open = self.open(|row| row.contained.is_none());
        let mut counts: HashMap<ObjectId, usize> = HashMap::new();
        for ids in open.iter().filter_map(|(_, row)| row.reference) {
            *counts.entry(ids.id).or_default() += 1;
        }
        let near = |(i, row): &(usize, Row)| {
            let ids = row.reference?;
            let few = counts.get(&ids.id).is_some_and(|n| *n <= MAX_NEAR);
            (few && row.exists == Some(Exists::Yes)).then(|| self.ask_near(*i, ids))
        };
        let work: Vec<_> = open.iter().filter_map(near).collect();
        at_most_4(work).await?;

        let mut histories: BTreeMap<ObjectId, (RefIds, Vec<usize>)> = BTreeMap::new();
        for (i, row) in self.open(|row| row.contained.is_none()) {
            if let Some(ids) = row.reference {
                let history = histories.entry(ids.id).or_insert((ids, Vec::new()));
                history.1.push(i);
            }
        }
        let work: Vec<_> = histories
            .values()
            .enumerate()
            .map(|(n, (ids, open))| self.ask_history(n, *ids, open))
            .collect();
        at_most_4(work).await
    }

    fn open(&self, is_open: impl Fn(&Row) -> bool) -> Vec<(usize, Row)> {
        let rows = self.rows();
        let rows = rows.iter().copied().enumerate();
        rows.filter(|(_, row)| is_open(row)).collect()
    }

    /// Asks for the commit alone, by its ID.
    async fn ask_commit(&self, index: usize) -> Result<(), RemoteError> {
        let Some(sha) = self.questions.get(index).map(|question| question.sha) else {
            return Ok(());
        };
        let dir = self.commit_dir(index);
        self.init(&dir, sha.kind()).await?;
        let trace = self.root.join(format!("trace-b-{index}"));
        let options = ["--depth=1", "--filter=tree:0"];
        let (exists, contained) = match self.fetch(&dir, &options, &sha, &trace).await? {
            Fetched::Done => match self.object_type(&dir, &sha).await?.as_deref() {
                Some("commit") => (Exists::Yes, None),
                Some("tag" | "tree" | "blob") => (Exists::No, Some(COMMIT_ABSENT)),
                _ => return Err(local("the fetched object is absent")),
            },
            Fetched::NotOurRef => (Exists::No, Some(COMMIT_ABSENT)),
            // The history of the ref can still have it.
            Fetched::RefusedById => (Exists::Unknown(REFUSED_BY_REMOTE), None),
            // A server can refuse an ID with other words.
            Fetched::Failed(Failure::Other) => (Exists::Unknown(Failure::Other.code()), None),
            Fetched::Failed(cause) => (Exists::Unknown(cause.code()), Some(cause.code())),
        };
        self.set(index, |row| {
            row.exists = Some(exists);
            let is_tip = row.reference.is_some_and(|ids| ids.commit == sha);
            if let Some(reason) = contained {
                row.contained.get_or_insert(Contained::Unknown(reason));
            } else if exists == Exists::Yes && is_tip {
                row.contained = Some(Contained::Yes);
            }
        });
        Ok(())
    }

    /// Asks for the history from the commit to the ref. It can prove only a "yes": the
    /// remote can leave out commits behind the start.
    async fn ask_near(&self, index: usize, ids: RefIds) -> Result<(), RemoteError> {
        let Some(sha) = self.questions.get(index).map(|question| question.sha) else {
            return Ok(());
        };
        let dir = self.commit_dir(index);
        // With this mark, the remote sends the complete history of each older side branch.
        match tokio::fs::remove_file(dir.join("shallow")).await {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        }
        let mut command = self.command(&dir)?;
        command.args(["update-ref", "refs/have/start", &sha.to_string()]);
        if !self.walk(command, &mut HashSet::new()).await? {
            return Err(local("git update-ref failed"));
        }
        let trace = self.root.join(format!("trace-c-{index}"));
        let fetched = self.fetch(&dir, &["--filter=tree:0"], &ids.id, &trace);
        if fetched.await? != Fetched::Done {
            return Ok(());
        }
        let mut open = HashSet::from([sha]);
        let command = self.history(&dir, true, &ids.commit)?;
        self.walk(command, &mut open).await?;
        if open.is_empty() {
            self.close_contained(index, Contained::Yes);
        }
        Ok(())
    }

    /// Asks for the complete history of a ref, for all its open questions.
    async fn ask_history(&self, n: usize, ids: RefIds, open: &[usize]) -> Result<(), RemoteError> {
        let dir = self.root.join(format!("d-{n}.git"));
        self.init(&dir, ids.id.kind()).await?;
        let trace = self.root.join(format!("trace-d-{n}"));
        let fetched = self.fetch(&dir, &["--filter=tree:0"], &ids.id, &trace);
        let refused = match fetched.await? {
            Fetched::Done => None,
            Fetched::NotOurRef | Fetched::RefusedById => Some(REFUSED_BY_REMOTE),
            Fetched::Failed(cause) => Some(cause.code()),
        };
        // The walk of a file tree has no commit and no error, which looks like a "no".
        let reason = match refused {
            None => {
                let kind = self.object_type(&dir, &ids.commit).await?;
                (kind.as_deref() != Some("commit")).then_some(REF_NOT_COMMIT)
            }
            refused => refused,
        };
        if let Some(reason) = reason {
            for index in open {
                self.close_contained(*index, Contained::Unknown(reason));
            }
            return Ok(());
        }

        let sha = |index: &usize| self.questions.get(*index).map(|question| question.sha);
        let asked: HashSet<ObjectId> = open.iter().filter_map(sha).collect();
        let mut absent = asked.clone();
        // This walk needs each parent, so its success proves the complete history. A mark of
        // a shallow remote would hide an absent parent.
        let shallow = tokio::fs::try_exists(dir.join("shallow")).await?;
        let strict = self.history(&dir, false, &ids.commit)?;
        let complete = self.walk(strict, &mut absent).await? && !shallow;
        if !complete {
            let lenient = self.history(&dir, true, &ids.commit)?;
            self.walk(lenient, &mut absent).await?;
        }
        let mut present = HashSet::new();
        for sha in asked.difference(&absent) {
            // A walk can name an absent parent.
            if self.object_type(&dir, sha).await?.as_deref() == Some("commit") {
                present.insert(*sha);
            }
        }
        for index in open {
            let Some(sha) = sha(index) else { continue };
            if present.contains(&sha) {
                self.set(*index, |row| {
                    row.exists = Some(Exists::Yes);
                    row.contained = Some(Contained::Yes);
                });
            } else if complete && absent.contains(&sha) {
                self.close_contained(*index, Contained::No);
            } else {
                self.close_contained(*index, Contained::Unknown(SHALLOW_REMOTE));
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The commands
// ---------------------------------------------------------------------------

/// Runs one phase. Each item of `work` runs one command at a time.
async fn at_most_4(
    work: Vec<impl Future<Output = Result<(), RemoteError>>>,
) -> Result<(), RemoteError> {
    stream::iter(work)
        .buffer_unordered(MAX_PROCESSES)
        .try_collect()
        .await
}

/// A constant text: the stderr of a local command can have a text of the remote.
fn local(text: &'static str) -> RemoteError {
    RemoteError::Local(std::io::Error::other(text))
}

impl Test<'_> {
    fn commit_dir(&self, index: usize) -> PathBuf {
        self.root.join(format!("b-{index}.git"))
    }

    /// A local command. It cannot contact the remote for an absent object.
    fn command(&self, dir: &Path) -> Result<Command, RemoteError> {
        self.access
            .local(dir)
            .map_err(|_| local("the private repository is not valid"))
    }

    async fn init(&self, dir: &Path, format: Kind) -> Result<(), RemoteError> {
        let mut command = base_command(self.access.git(), self.access.dir());
        command
            .args(["init", "--quiet", "--bare", "--template="])
            .arg(format!("--object-format={format}"))
            .arg(dir);
        if self.walk(command, &mut HashSet::new()).await? {
            Ok(())
        } else {
            Err(local("git init failed"))
        }
    }

    async fn fetch(
        &self,
        dir: &Path,
        options: &[&str],
        id: &ObjectId,
        trace: &Path,
    ) -> Result<Fetched, RemoteError> {
        // `local` checks the configuration of the repository.
        self.command(dir)?;
        let dir = dir
            .to_str()
            .ok_or_else(|| local("the cache path is not UTF-8"))?;
        let name = id.to_string();
        let mut args = vec!["--git-dir", dir, "fetch"];
        args.extend(FETCH_OPTIONS);
        args.extend(options);
        args.extend(["origin", &name]);
        let command = RemoteCommand {
            args: &args,
            config: &fetch_config(self.access),
            stdin: None,
            max_stdout: MAX_FETCH_OUTPUT,
            deadline: self.deadline,
        };
        self.access.fetch_id(command, id, trace).await
    }

    /// The commits of the history of `tip`. Without `lenient`, an absent parent is an error.
    fn history(&self, dir: &Path, lenient: bool, tip: &ObjectId) -> Result<Command, RemoteError> {
        let mut command = self.command(dir)?;
        command.arg("rev-list");
        if lenient {
            command.arg("--missing=allow-any");
        }
        command.arg(tip.to_string());
        Ok(command)
    }

    /// None if the object is absent.
    async fn object_type(&self, dir: &Path, id: &ObjectId) -> Result<Option<String>, RemoteError> {
        let mut command = self.command(dir)?;
        command.args(["cat-file", "-t", &id.to_string()]);
        command.stdin(Stdio::null()).stdout(Stdio::piped());
        command.stderr(Stdio::null());
        let (mut child, group) = self.access.start(&mut command)?;
        let mut kind = String::new();
        if let Some(mut out) = child.stdout.take() {
            out.read_to_string(&mut kind).await?;
        }
        let status = child.wait().await?;
        group.finish();
        Ok(status.success().then(|| kind.trim_end().to_owned()))
    }

    /// Runs a local command to its end, removes each ID of its stdout from `open`, and
    /// returns whether it succeeded. The list of a long history is not in the memory.
    async fn walk(
        &self,
        mut command: Command,
        open: &mut HashSet<ObjectId>,
    ) -> Result<bool, RemoteError> {
        command.stdin(Stdio::null()).stdout(Stdio::piped());
        command.stderr(Stdio::null());
        let (mut child, group) = self.access.start(&mut command)?;
        if let Some(out) = child.stdout.take() {
            let mut out = BufReader::new(out);
            let mut line = Vec::new();
            while out.read_until(b'\n', &mut line).await? > 0 {
                if let Ok(id) = ObjectId::from_hex(line.trim_ascii_end()) {
                    open.remove(&id);
                }
                line.clear();
            }
        }
        let status = child.wait().await?;
        group.finish();
        Ok(status.success())
    }
}
