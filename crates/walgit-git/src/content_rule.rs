//! The contents that a repository must have: an ordered path list, and the blobs
//! that it selects from the history between a start commit and a tip.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{ChildStdout, Stdio};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

use gix::bstr::{BStr, BString, ByteSlice};
use gix::glob::wildmatch::Mode;
use gix_hash::ObjectId;
use walgit_config::ContentsConfig;

use crate::content_test::{Refusal, RefusalReason};
use crate::special_files::{self, SpecialFiles};
use crate::stop::{ChildClock, StopSignal};
use crate::{AbsentSet, GitError, git_command_in};

/// Time between two looks at the stop signal while `git` writes nothing.
const STOP_POLL: Duration = Duration::from_millis(50);

const MAX_PATTERNS: usize = 1024;
const MAX_PATTERN_BYTES: usize = 256;
/// `wildmatch` gives up at 64 nested runs, and reports that as "no match".
const MAX_STAR_RUNS: usize = 32;
const CLASS_NAMES: [&[u8]; 12] = [
    b"alnum", b"alpha", b"blank", b"cntrl", b"digit", b"graph", b"lower", b"print", b"punct",
    b"space", b"upper", b"xdigit",
];

/// Ordered path patterns. The last matching pattern wins, a leading `!` excludes,
/// and an empty list allows every path. Letters match without regard to ASCII case.
///
/// A pattern without `/` matches the last component of a path. Otherwise the
/// pattern matches the full path, `*` stays inside one component, and a component
/// `**` stands for any number of components.
///
/// After [`PathList::and`], a path must pass each of the lists.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PathList {
    lists: Vec<Vec<Pattern>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Pattern {
    exclude: bool,
    base_name: bool,
    parts: Vec<Part>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Part {
    AnyDirs,
    Glob(BString),
}

impl PathList {
    /// Refuses every pattern that could never match. The error names the position
    /// of the pattern, not its text.
    pub fn parse(patterns: &[String]) -> Result<Self, GitError> {
        if patterns.len() > MAX_PATTERNS {
            return Err(GitError::InvalidInput(format!(
                "more than {MAX_PATTERNS} path patterns"
            )));
        }
        let mut parsed = Vec::with_capacity(patterns.len());
        for (n, text) in (1..).zip(patterns) {
            let pattern = Pattern::parse(text)
                .map_err(|reason| GitError::InvalidInput(format!("path pattern {n}: {reason}")))?;
            parsed.push(pattern);
        }
        if !parsed.is_empty() && parsed.iter().all(|p| p.exclude) {
            return Err(GitError::InvalidInput(
                "every path pattern excludes, so the list allows no path".into(),
            ));
        }
        let mut lists = Vec::new();
        if !parsed.is_empty() {
            lists.push(parsed);
        }
        Ok(Self { lists })
    }

    /// The list that allows a path only if `self` and `other` allow it.
    #[must_use]
    pub fn and(&self, other: &Self) -> Self {
        Self {
            lists: [self.lists.as_slice(), &other.lists].concat(),
        }
    }

    pub fn allows(&self, path: &BStr) -> bool {
        if self.lists.is_empty() {
            return true;
        }
        let components: Vec<&BStr> = path.split(|b| *b == b'/').map(ByteSlice::as_bstr).collect();
        self.lists.iter().all(|patterns| {
            patterns
                .iter()
                .rfind(|p| p.matches(&components))
                .is_some_and(|p| !p.exclude)
        })
    }
}

/// The parsed form of [`ContentsConfig`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContentRule {
    max_file_bytes: Option<u64>,
    text_only: bool,
    paths: PathList,
}

impl ContentRule {
    pub fn parse(config: &ContentsConfig) -> Result<Self, GitError> {
        Ok(Self {
            max_file_bytes: config.max_file_bytes,
            text_only: config.text_only,
            paths: PathList::parse(&config.paths)?,
        })
    }

    /// The paths of the rule together with the list of a record or of a request.
    pub fn paths_with(&self, list: &PathList) -> PathList {
        self.paths.and(list)
    }

    /// The path patterns of the rule. None if it has no pattern.
    pub fn paths(&self) -> Option<&PathList> {
        (self.paths != PathList::default()).then_some(&self.paths)
    }

    /// Whether the rule examines the contents and not only their paths.
    pub fn tests_contents(&self) -> bool {
        self.max_file_bytes.is_some() || self.text_only
    }

    pub(crate) fn text_only(&self) -> bool {
        self.text_only
    }

    pub(crate) fn too_large(&self, size: u64) -> bool {
        self.max_file_bytes.is_some_and(|max| size > max)
    }

    /// Whether the rule also refuses a content that an older rule refused.
    pub fn still_refuses(&self, refusal: &Refusal) -> bool {
        self.too_large(refusal.size) || (refusal.reason == RefusalReason::Binary && self.text_only)
    }
}

impl Pattern {
    fn parse(text: &str) -> Result<Self, &'static str> {
        if text.len() > MAX_PATTERN_BYTES {
            return Err("longer than 256 bytes");
        }
        if text.chars().any(char::is_control) {
            return Err("a control character");
        }
        let (exclude, rest) = text
            .strip_prefix('!')
            .map_or((false, text), |rest| (true, rest));
        if rest.is_empty() {
            return Err("empty");
        }
        if rest.split('/').any(str::is_empty) {
            return Err("a `/` at the start, at the end or next to a `/`");
        }
        let mut previous = b'/';
        let star_runs = rest
            .bytes()
            .filter(|b| std::mem::replace(&mut previous, *b) != b'*' && *b == b'*')
            .count();
        if star_runs > MAX_STAR_RUNS {
            return Err("more than 32 runs of `*`");
        }

        let base_name = !rest.contains('/');
        let mut parts = Vec::new();
        for part in rest.split('/') {
            if !base_name && part.len() > 1 && part.bytes().all(|b| b == b'*') {
                if parts.last() != Some(&Part::AnyDirs) {
                    parts.push(Part::AnyDirs);
                }
            } else {
                check_glob(part.as_bytes())?;
                parts.push(Part::Glob(part.into()));
            }
        }
        if parts.last() == Some(&Part::AnyDirs) {
            // `docs/**` needs something below `docs`.
            parts.push(Part::Glob("*".into()));
        }
        Ok(Self {
            exclude,
            base_name,
            parts,
        })
    }

    /// One component at a time, and back only to the last `**`. The work is thus
    /// at most parts times components; `wildmatch` on a full path is exponential
    /// in the number of `**`.
    fn matches(&self, components: &[&BStr]) -> bool {
        let components = if self.base_name {
            components.last().map_or(&[][..], std::slice::from_ref)
        } else {
            components
        };
        let (mut part, mut component) = (0, 0);
        let mut last_any: Option<(usize, usize)> = None;
        loop {
            match (self.parts.get(part), components.get(component)) {
                (None, None) => return true,
                (Some(Part::AnyDirs), _) => {
                    part += 1;
                    last_any = Some((part, component));
                    continue;
                }
                // A longer `**` leaves even fewer components.
                (Some(Part::Glob(_)), None) => return false,
                (Some(Part::Glob(glob)), Some(name))
                    if gix::glob::wildmatch(
                        glob.as_bstr(),
                        name,
                        Mode::NO_MATCH_SLASH_LITERAL | Mode::IGNORE_CASE,
                    ) =>
                {
                    part += 1;
                    component += 1;
                    continue;
                }
                (Some(Part::Glob(_)) | None, Some(_)) => {}
            }
            let Some((after_any, taken)) = last_any else {
                return false;
            };
            part = after_any;
            component = taken + 1;
            last_any = Some((part, component));
        }
    }
}

/// `wildmatch` reports a malformed component as "no match", so find it here.
fn check_glob(part: &[u8]) -> Result<(), &'static str> {
    let mut rest = part;
    while let Some((byte, tail)) = rest.split_first() {
        rest = match byte {
            b'\\' => tail.get(1..).ok_or("a `\\` at the end of a component")?,
            b'[' => check_set(tail)?,
            _ => tail,
        };
    }
    Ok(())
}

/// Checks a set from the byte after its `[`, and returns the bytes after its `]`.
fn check_set(set: &[u8]) -> Result<&[u8], &'static str> {
    const OPEN: &str = "a `[` without `]` in the same component";
    let mut rest = set
        .strip_prefix(b"!")
        .or_else(|| set.strip_prefix(b"^"))
        .unwrap_or(set);
    let mut first = true;
    loop {
        if let Some(class) = rest.strip_prefix(b"[:") {
            let end = class.iter().position(|b| *b == b']').ok_or(OPEN)?;
            let (name, tail) = class.split_at(end);
            if !name
                .strip_suffix(b":")
                .is_some_and(|name| CLASS_NAMES.contains(&name))
            {
                return Err("an unknown class name");
            }
            rest = tail.get(1..).ok_or(OPEN)?;
        } else if !first && rest.starts_with(b"-[:") {
            // `wildmatch` reads this `[` as the end of a range, not as a class.
            return Err("a range that ends at a class");
        } else {
            let (byte, tail) = rest.split_first().ok_or(OPEN)?;
            rest = match byte {
                b']' if !first => return Ok(tail),
                b'\\' => tail.get(1..).ok_or(OPEN)?,
                _ => tail,
            };
        }
        first = false;
    }
}

/// The blobs of a history. The sets are disjoint: a blob with one allowed path is
/// in `required`, whatever its other paths are.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Selection {
    pub required: AbsentSet,
    pub excluded: AbsentSet,
    /// The special files of both sets.
    pub special: SpecialFiles,
}

/// The blobs in the tree of each start and in the trees of the commits that `tip` has
/// and no start has. A start that comes after another start adds nothing: the commits
/// from the older one to `tip` include it. Reads commits and trees only, so the blobs
/// can be absent. A tree can name one subtree many times, so a few objects can
/// have more paths than any walk can read: only `stop` limits the time.
/// Blocks: call it on a blocking thread.
pub fn select_contents(
    git_dir: &Path,
    starts: &[ObjectId],
    tip: &ObjectId,
    paths: &PathList,
    stop: &StopSignal,
) -> Result<Selection, GitError> {
    let starts = first_starts(git_dir, starts, stop)?;
    let tip = peel_to_commit(git_dir, tip, stop)?;
    let input = diff_input(git_dir, &starts, &tip, stop)?;

    // Whether the blob has an allowed path.
    let mut contents: HashMap<ObjectId, bool> = HashMap::new();
    let mut special = SpecialFiles::new();
    let mut note = |mode: &[u8], id: ObjectId, path: &[u8]| {
        let allowed = contents.entry(id).or_insert(false);
        *allowed = *allowed || paths.allows(path.as_bstr());
        // `git` does not read the content of a symlink.
        if mode != b"120000" {
            special_files::note(&mut special, id, path);
        }
    };

    for start in &starts {
        tree_contents(git_dir, start, stop, &mut note)?;
    }

    if !input.is_empty() {
        changed_contents(git_dir, input.as_bytes(), stop, &mut note)?;
    }

    let (required, excluded): (Vec<_>, Vec<_>) =
        contents.into_iter().partition(|(_, allowed)| *allowed);
    let set = |ids: Vec<(ObjectId, bool)>| {
        AbsentSet::from_unsorted(ids.into_iter().map(|(id, _)| id).collect())
    };
    Ok(Selection {
        required: set(required),
        excluded: set(excluded),
        special,
    })
}

/// Gives mode, ID and path of each content in the tree to which `id` leads.
pub(crate) fn tree_contents(
    git_dir: &Path,
    id: &ObjectId,
    stop: &StopSignal,
    note: &mut impl FnMut(&[u8], ObjectId, &[u8]),
) -> Result<(), GitError> {
    let id = id.to_string();
    let args = ["ls-tree", "-r", "-z", "--full-tree", &id];
    git_records(git_dir, &args, b"", 0, stop, |record| {
        // `<mode> <type> <id>\t<path>`
        let (entry, path) = record
            .split_once_str("\t")
            .ok_or_else(|| unexpected("ls-tree"))?;
        let mut fields = entry.split(|b| *b == b' ');
        let mode = fields.next().unwrap_or_default();
        if fields.next() != Some(b"commit") {
            note(mode, parse_id(fields.next(), "ls-tree")?, path);
        }
        Ok(())
    })
}

/// Gives mode, ID and path of each content that the commits of `input` bring, compared
/// with each parent. `input` is the input of `diff-tree --stdin`.
fn changed_contents(
    git_dir: &Path,
    input: &[u8],
    stop: &StopSignal,
    each: &mut impl FnMut(&[u8], ObjectId, &[u8]),
) -> Result<(), GitError> {
    let args = [
        "diff-tree",
        "--stdin",
        "-r",
        "-m",
        "--root",
        "--no-commit-id",
        "--raw",
        "--no-renames",
        "--no-abbrev",
        "-z",
    ];
    // `:<old mode> <new mode> <old id> <new id> <status>`, then the path.
    let mut path_follows = false;
    let mut content: Option<(Vec<u8>, ObjectId)> = None;
    git_records(git_dir, &args, input, 0, stop, |record| {
        path_follows = !path_follows;
        if !path_follows {
            if let Some((mode, id)) = content.take() {
                each(&mode, id, record);
            }
            return Ok(());
        }
        let entry = record
            .strip_prefix(b":")
            .ok_or_else(|| unexpected("diff-tree"))?;
        let mut fields = entry.split(|b| *b == b' ').skip(1);
        let mode = fields.next().unwrap_or_default();
        // A deletion and a submodule have no content here.
        if !matches!(mode, b"000000" | b"160000") {
            content = Some((mode.to_vec(), parse_id(fields.nth(1), "diff-tree")?));
        }
        Ok(())
    })?;
    if path_follows {
        return Err(unexpected("diff-tree"));
    }
    Ok(())
}

/// Whether each of `ids` has an allowed path in the history of `tips`. An ID without a
/// path is absent. None if a commit or a tree is absent: it can hide a path.
/// Blocks: call it on a blocking thread.
pub(crate) fn allowed_in_history(
    git_dir: &Path,
    tips: &str,
    ids: &[ObjectId],
    paths: &PathList,
    stop: &StopSignal,
) -> Result<Option<HashMap<ObjectId, bool>>, GitError> {
    let args = [
        "rev-list",
        "--objects",
        "--filter=blob:none",
        "--missing=print",
        "--stdin",
    ];
    let mut complete = true;
    git_records(git_dir, &args, tips.as_bytes(), b'\n', stop, |record| {
        complete = complete && !record.starts_with(b"?");
        Ok(())
    })?;
    if !complete {
        return Ok(None);
    }
    let mut commits = Vec::new();
    let args = ["rev-list", "--stdin"];
    git_records(git_dir, &args, tips.as_bytes(), b'\n', stop, |record| {
        commits.extend_from_slice(record);
        commits.push(b'\n');
        Ok(())
    })?;
    let ids: HashSet<&ObjectId> = ids.iter().collect();
    let mut found = HashMap::new();
    if !commits.is_empty() {
        changed_contents(git_dir, &commits, stop, &mut |_, id, path| {
            if ids.contains(&id) {
                let allowed = found.entry(id).or_insert(false);
                *allowed = *allowed || paths.allows(path.as_bstr());
            }
        })?;
    }
    Ok(Some(found))
}

/// Commits of the first `diff-tree` process of [`permitted_in_history`]. Each later process
/// gets ten times as many: a new content is near the tip, and a full walk needs few processes.
const FIRST_BLOCK: usize = 1000;

/// Those of `ids` that have an allowed path in the history of `commits`, and the special
/// files among them. It walks the newest commits first and ends when it found each ID, so
/// an ID without an allowed path costs the walk of the complete history.
/// Blocks: call it on a blocking thread.
pub(crate) fn permitted_in_history(
    git_dir: &Path,
    commits: &[ObjectId],
    ids: &[ObjectId],
    paths: &PathList,
    stop: &StopSignal,
) -> Result<(AbsentSet, SpecialFiles), GitError> {
    let mut open: HashSet<ObjectId> = ids.iter().copied().collect();
    let mut found = Vec::new();
    let mut special = SpecialFiles::new();
    if open.is_empty() || commits.is_empty() {
        return Ok((AbsentSet::default(), special));
    }
    let line = |id: &ObjectId| format!("{id}\n");
    let tips: Vec<_> = commits.iter().map(line).collect();
    let mut history = Vec::new();
    let args = ["rev-list", "--topo-order", "--stdin"];
    git_records(
        git_dir,
        &args,
        tips.concat().as_bytes(),
        b'\n',
        stop,
        |record| {
            history.push(parse_id(Some(record), "rev-list")?);
            Ok(())
        },
    )?;
    let candidates = open.clone();
    let (mut rest, mut size) = (&history[..], FIRST_BLOCK);
    while !rest.is_empty() && !open.is_empty() {
        let (block, older) = rest.split_at(size.min(rest.len()));
        (rest, size) = (older, size.saturating_mul(10));
        let input: Vec<_> = block.iter().map(line).collect();
        changed_contents(
            git_dir,
            input.concat().as_bytes(),
            stop,
            &mut |mode, id, path| {
                if !candidates.contains(&id) {
                    return;
                }
                if mode != b"120000" {
                    special_files::note(&mut special, id, path);
                }
                if paths.allows(path.as_bstr()) && open.remove(&id) {
                    found.push(id);
                }
            },
        )?;
    }
    Ok((AbsentSet::from_unsorted(found), special))
}

/// The commits of `starts` without those that have another start as an ancestor.
fn first_starts(
    git_dir: &Path,
    starts: &[ObjectId],
    stop: &StopSignal,
) -> Result<Vec<ObjectId>, GitError> {
    let peel = |id| peel_to_commit(git_dir, id, stop);
    let mut commits = starts.iter().map(peel).collect::<Result<Vec<_>, _>>()?;
    commits.sort_unstable();
    commits.dedup();
    if commits.is_empty() {
        return Err(GitError::Protocol("no start of a range".into()));
    }
    if commits.len() == 1 {
        return Ok(commits);
    }
    // Each parent comes before its children, so one pass gives all answers.
    let input: Vec<_> = commits.iter().map(|id| format!("{id}\n")).collect();
    let args = [
        "rev-list",
        "--parents",
        "--topo-order",
        "--reverse",
        "--stdin",
    ];
    let mut after: HashSet<ObjectId> = HashSet::new();
    let input = input.concat();
    git_records(git_dir, &args, input.as_bytes(), b'\n', stop, |record| {
        let (commit, parents) = commit_and_parents(record)?;
        let follows = |id: &ObjectId| after.contains(id) || commits.binary_search(id).is_ok();
        if parents.iter().any(follows) {
            after.insert(commit);
        }
        Ok(())
    })?;
    commits.retain(|id| !after.contains(id));
    Ok(commits)
}

/// One record of `rev-list --parents`.
fn commit_and_parents(record: &[u8]) -> Result<(ObjectId, Vec<ObjectId>), GitError> {
    let mut ids = record.split(|b| *b == b' ');
    let commit = parse_id(ids.next(), "rev-list")?;
    let parents = ids.map(|id| parse_id(Some(id), "rev-list"));
    Ok((commit, parents.collect::<Result<_, _>>()?))
}

/// The input of `diff-tree`: one line for each commit of the range, and a second
/// line that compares with a start where the parents do not lead to one. A side
/// branch that forked earlier, or a tip that is not in the range, otherwise has paths
/// that no comparison shows. The selection has the complete tree of each start, so one
/// comparison with any start is sufficient.
fn diff_input(
    git_dir: &Path,
    starts: &[ObjectId],
    tip: &ObjectId,
    stop: &StopSignal,
) -> Result<String, GitError> {
    let start = starts.first().ok_or_else(|| unexpected("rev-list"))?;
    let mut range: Vec<(ObjectId, Vec<ObjectId>)> = Vec::new();
    let mut input = format!("{tip}\n");
    for start in starts {
        input.extend(["^", &start.to_string(), "\n"]);
    }
    let args = ["rev-list", "--parents", "--stdin"];
    git_records(git_dir, &args, input.as_bytes(), b'\n', stop, |record| {
        range.push(commit_and_parents(record)?);
        Ok(())
    })?;

    let commits: HashSet<ObjectId> = range.iter().map(|(commit, _)| *commit).collect();
    let covered = |id: &ObjectId| starts.contains(id) || commits.contains(id);
    let mut lines = Vec::with_capacity(range.len() + 1);
    for (commit, parents) in &range {
        lines.push(format!("{commit}\n"));
        if !parents.iter().all(covered) {
            lines.push(format!("{commit} {start}\n"));
        }
    }
    if !covered(tip) {
        lines.push(format!("{tip} {start}\n"));
    }
    Ok(lines.concat())
}

/// The IDs of `ids` that the repository and its alternates do not have. An object
/// that is not a blob is an error. Blocks: call it on a blocking thread.
pub fn missing_contents(
    git_dir: &Path,
    ids: &AbsentSet,
    stop: &StopSignal,
) -> Result<AbsentSet, GitError> {
    if ids.is_empty() {
        return Ok(AbsentSet::default());
    }
    let lines: Vec<String> = ids.as_slice().iter().map(ToString::to_string).collect();
    let input = lines.join("\n") + "\n";
    let mut expected = ids.as_slice().iter();
    let mut missing = Vec::new();
    let args = ["cat-file", "--batch-check", "--buffer"];
    git_records(git_dir, &args, input.as_bytes(), b'\n', stop, |record| {
        let id = expected
            .next()
            .ok_or_else(|| GitError::Fsck("more answers than objects".into()))?;
        let mut fields = record.split(|b| *b == b' ');
        let same_id = fields.next() == Some(id.to_string().as_bytes());
        match fields.next() {
            Some(b"missing") if same_id => missing.push(*id),
            Some(b"blob") if same_id => {}
            _ => return Err(GitError::Fsck(format!("object {id} is not a blob"))),
        }
        Ok(())
    })?;
    if let Some(id) = expected.next() {
        return Err(GitError::Fsck(format!("no answer for object {id}")));
    }
    Ok(AbsentSet::from_unsorted(missing))
}

fn peel_to_commit(git_dir: &Path, id: &ObjectId, stop: &StopSignal) -> Result<ObjectId, GitError> {
    let mut commit = None;
    let args = ["rev-parse", "--verify", &format!("{id}^{{commit}}")];
    git_records(git_dir, &args, b"", b'\n', stop, |record| {
        commit = Some(parse_id(Some(record), "rev-parse")?);
        Ok(())
    })?;
    commit.ok_or_else(|| unexpected("rev-parse"))
}

fn parse_id(field: Option<&[u8]>, command: &str) -> Result<ObjectId, GitError> {
    field
        .and_then(|hex| ObjectId::from_hex(hex).ok())
        .ok_or_else(|| unexpected(command))
}

fn unexpected(command: &str) -> GitError {
    GitError::Protocol(format!("unexpected output of git {command}"))
}

/// Runs `git` and gives each record of its output to `each`. The objects are
/// those of the repository: no replacement and no fetch on demand. An error means
/// that `each` can have seen a part of the output only. `stop` ends `git` also while it
/// writes nothing.
pub(crate) fn git_records(
    git_dir: &Path,
    args: &[&str],
    input: &[u8],
    separator: u8,
    stop: &StopSignal,
    each: impl FnMut(&[u8]) -> Result<(), GitError>,
) -> Result<(), GitError> {
    with_git(git_dir, args, input, stop, |output| {
        read_records(output, separator, stop, each)
    })
}

/// Runs `git` as [`git_records`] does. `read` gets its output and returns whether the
/// output was complete.
pub(crate) fn with_git(
    git_dir: &Path,
    args: &[&str],
    input: &[u8],
    stop: &StopSignal,
    read: impl FnOnce(ChildStdout) -> Result<bool, GitError>,
) -> Result<(), GitError> {
    let mut child = git_command_in(git_dir)?
        .current_dir(git_dir)
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let pipes = (child.stdin.take(), child.stdout.take(), child.stderr.take());
    let (Some(mut stdin), Some(stdout), Some(mut stderr)) = pipes else {
        return Err(std::io::Error::other("git pipes unavailable").into());
    };

    // A full pipe blocks `git`, so all three pipes move at the same time.
    let (read, written, message, ended) = std::thread::scope(|scope| {
        let writer = scope.spawn(move || stdin.write_all(input));
        let messages = scope.spawn(move || {
            let mut text = Vec::new();
            stderr.read_to_end(&mut text).map(|_| text)
        });
        let (failed, failure) = mpsc::channel::<()>();
        let child = &mut child;
        let mut clock = ChildClock::new(stop, child.id());
        let watcher = scope.spawn(move || {
            let result = loop {
                match failure.recv_timeout(STOP_POLL) {
                    Ok(()) => break Ok(()),
                    Err(RecvTimeoutError::Disconnected) => return Ok(()),
                    Err(RecvTimeoutError::Timeout) => {}
                }
                if let Err(e) = clock.check() {
                    break Err(e);
                }
            };
            // The pipes end with the process.
            let _ = child.kill();
            result
        });
        let read = read(stdout);
        if read.is_err() {
            let _ = failed.send(());
        }
        let (written, message) = (writer.join(), messages.join());
        // The end of the channel ends the watcher.
        drop(failed);
        (read, written, message, watcher.join())
    });
    let status = child.wait()?;
    let complete = read?;
    let stopped = |_| GitError::Protocol("git pipe thread stopped".into());
    ended.map_err(stopped)??;
    let message = message.map_err(stopped)??;
    if !status.success() {
        return Err(GitError::Subprocess {
            cmd: format!("git {}", args.join(" ")),
            status: status.code(),
            stderr: String::from_utf8_lossy(&message).into_owned(),
        });
    }
    // After the exit code: a `git` that failed early also closes its input.
    written.map_err(stopped)??;
    if !complete {
        return Err(unexpected(args.first().unwrap_or(&"")));
    }
    Ok(())
}

/// Returns whether the last record was complete.
fn read_records(
    output: impl Read,
    separator: u8,
    stop: &StopSignal,
    mut each: impl FnMut(&[u8]) -> Result<(), GitError>,
) -> Result<bool, GitError> {
    let mut output = BufReader::new(output);
    let mut record = Vec::new();
    loop {
        record.clear();
        if output.read_until(separator, &mut record)? == 0 {
            return Ok(true);
        }
        let Some(content) = record.strip_suffix(&[separator]) else {
            return Ok(false);
        };
        stop.check()?;
        each(content)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(patterns: &[&str]) -> PathList {
        let patterns: Vec<String> = patterns.iter().map(|p| (*p).to_owned()).collect();
        PathList::parse(&patterns).unwrap()
    }

    fn refusal(patterns: &[String]) -> String {
        match PathList::parse(patterns) {
            Err(GitError::InvalidInput(text)) => text,
            other => panic!("{patterns:?}: {other:?}"),
        }
    }

    #[test]
    fn a_path_must_pass_each_list() {
        let both = list(&["src/**"]).and(&list(&["**", "!*.png"]));
        for (path, allowed) in [("src/a", true), ("src/a.png", false), ("a", false)] {
            assert_eq!(both.allows(path.into()), allowed, "{path}");
        }
        let one = list(&["src/**"]);
        assert_eq!(one.and(&PathList::default()), one);
        assert_eq!(PathList::default().and(&one), one);
        assert_eq!(list(&[]).and(&list(&[])), PathList::default());
    }

    #[test]
    fn a_wider_rule_no_longer_refuses() {
        let rule = |max_file_bytes, text_only| {
            let paths = Vec::new();
            ContentRule::parse(&ContentsConfig {
                max_file_bytes,
                text_only,
                paths,
            })
            .unwrap()
        };
        let refusal = |reason, size| Refusal { reason, size };
        let large = refusal(RefusalReason::TooLarge, 11);
        let binary = refusal(RefusalReason::Binary, 5);
        assert!(rule(Some(10), false).still_refuses(&large));
        assert!(!rule(Some(11), true).still_refuses(&large));
        assert!(rule(None, true).still_refuses(&binary));
        assert!(!rule(Some(5), false).still_refuses(&binary));
        assert!(rule(Some(4), false).still_refuses(&binary));
        assert!(!rule(None, false).tests_contents());
    }

    #[test]
    fn patterns_match_whole_components() {
        let cases: [(&str, &[&str], &[&str]); 9] = [
            ("*.png", &["LOGO.PNG", "a/b/x.png"], &["x.png/readme"]),
            ("docs/*", &["docs/a"], &["docs/a/b", "x/docs/a"]),
            ("docs/**", &["docs/a", "docs/a/b"], &["docs", "x/docs/a"]),
            (
                "**/gen/*.rs",
                &["gen/a.rs", "x/y/gen/a.rs", "gen/gen/a.rs"],
                &["gen/x/a.rs"],
            ),
            ("docs", &["docs", "a/b/docs"], &["docs/a"]),
            ("a/**/**/z", &["a/z", "a/b/c/z"], &["a/b", "z"]),
            ("a/***/z", &["a/z", "a/b/c/z"], &["az"]),
            ("\\!x", &["!x", "a/!x"], &["x"]),
            (
                "v[[:digit:]]/[]a-c!]",
                &["v1/]", "v2/B", "v3/!"],
                &["va/a", "v1/d"],
            ),
        ];
        for (pattern, matching, other) in cases {
            let list = list(&[pattern]);
            for path in matching {
                assert!(list.allows(path.as_bytes().as_bstr()), "{pattern}: {path}");
            }
            for path in other {
                assert!(!list.allows(path.as_bytes().as_bstr()), "{pattern}: {path}");
            }
        }
    }

    #[test]
    fn last_match_wins_and_an_empty_list_allows_all() {
        assert!(list(&[]).allows(b"a/b".as_bstr()));
        let list = list(&["*.txt", "!docs/**", "docs/keep.txt"]);
        assert!(list.allows(b"a.txt".as_bstr()));
        assert!(!list.allows(b"docs/a.txt".as_bstr()));
        assert!(list.allows(b"docs/keep.txt".as_bstr()));
        assert!(!list.allows(b"a.rs".as_bstr()));
        assert!(list.allows(b"dir\xff/\xfe.txt".as_bstr()));
    }

    #[test]
    fn patterns_that_cannot_match_are_refused_by_position() {
        let long = "x".repeat(257);
        let runs = "*a".repeat(33);
        for (pattern, reason) in [
            ("", "empty"),
            ("!", "empty"),
            (long.as_str(), "longer than 256 bytes"),
            ("secret\n", "control character"),
            ("/secret", "a `/` at the start"),
            ("secret/", "a `/` at the start"),
            ("secret//x", "a `/` at the start"),
            ("secret\\", "a `\\` at the end"),
            ("secret\\/x", "a `\\` at the end"),
            ("secret[a", "a `[` without `]`"),
            ("secret[]", "a `[` without `]`"),
            ("secret[a/b]", "a `[` without `]`"),
            ("secret[[:alpha:]", "a `[` without `]`"),
            ("secret[[:word:]]", "unknown class name"),
            ("secret[[:alpha]]", "unknown class name"),
            ("secret[a-[:alpha:][]", "a range that ends at a class"),
            (runs.as_str(), "more than 32 runs"),
        ] {
            let text = refusal(&["*".to_owned(), pattern.to_owned()]);
            assert!(text.starts_with("path pattern 2: "), "{pattern:?}: {text}");
            assert!(text.contains(reason), "{pattern:?}: {text}");
            assert!(!text.contains("secret"), "{pattern:?}: {text}");
        }
        assert!(refusal(&vec!["x".to_owned(); 1025]).starts_with("more than 1024"));
        assert!(refusal(&["!x".to_owned(), "!y".to_owned()]).starts_with("every path pattern"));
        let limits = vec![format!("!{}", "x".repeat(255)), "*a".repeat(32)];
        assert!(PathList::parse(&limits).is_ok());
    }

    #[test]
    fn many_any_dirs_do_not_multiply_the_work() {
        let pattern = format!("{}/zz", ["**/a"; 30].join("/"));
        let path = format!("{}b", "a/".repeat(200));
        assert!(!list(&[&pattern]).allows(path.as_bytes().as_bstr()));
        let path = format!("{}zz", "a/".repeat(200));
        assert!(list(&[&pattern]).allows(path.as_bytes().as_bstr()));
    }
}
