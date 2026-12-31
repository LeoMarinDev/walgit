//! All files below one directory of one commit, in pages.
//!
//! Git sorts a tree as if the name of each directory had a `/` at its end. A walk in the
//! sequence of the trees thus gives the byte order of the complete paths.

use std::collections::{HashMap, HashSet};

use gix_hash::ObjectId;
use gix_object::tree::EntryKind;
use gix_object::{CommitRefIter, Header, Kind, TreeRefIter};

use crate::GitError;
use crate::reached::{LocalObjects, Objects, find};
use crate::stop::StopSignal;

/// The start of the next page is a path, and it must fit into a URL.
pub const MAX_PATH_BYTES: usize = 8 * 1024;
/// One long directory name can occur in each path of a page.
const MAX_PAGE_PATH_BYTES: usize = 8 * 1024 * 1024;
/// A small pack can have many nested trees with many entries, and the walk keeps all of them.
const MAX_OPEN_BYTES: usize = 64 * 1024 * 1024;
const LOOK_AHEAD: usize = 32;

/// Objects for a list. A source with slow reads can read many at the same time.
pub trait ListObjects: Objects {
    /// Reads trees that the walk possibly needs next. The walk reads each one again and
    /// reports its error, so this function gives none.
    fn warm(&self, _trees: &[ObjectId]) {}

    /// In the sequence of `ids`. `None` is a proven absence.
    fn headers(
        &self,
        ids: &[ObjectId],
        stop: &StopSignal,
    ) -> Result<Vec<Option<Header>>, GitError> {
        let mut headers = Vec::with_capacity(ids.len());
        for id in ids {
            stop.check()?;
            headers.push(self.try_header(id).map_err(GitError::Gix)?);
        }
        Ok(headers)
    }
}

impl ListObjects for LocalObjects<'_> {}

pub struct ListRequest {
    pub commit: ObjectId,
    /// Without `/` at its start and its end. Empty for the root.
    pub directory: Vec<u8>,
    /// The complete path of the last entry of the page before.
    pub after: Option<Vec<u8>>,
    pub entries: usize,
}

/// A file, a symbolic link or a submodule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedFile {
    /// From the root of the repository.
    pub path: Vec<u8>,
    pub kind: EntryKind,
    pub id: ObjectId,
    /// `None` for a submodule and for a blob that no pack has.
    pub size: Option<u64>,
}

#[derive(Debug)]
pub struct FilePage {
    pub files: Vec<ListedFile>,
    pub more: bool,
}

#[derive(Debug)]
pub enum ListError {
    /// The commit is absent, or the ID names another type of object.
    NoCommit,
    /// The commit has no directory with this path.
    NoDirectory,
    Git(GitError),
}

impl From<GitError> for ListError {
    fn from(e: GitError) -> Self {
        ListError::Git(e)
    }
}

struct Entry {
    name: Vec<u8>,
    kind: EntryKind,
    id: ObjectId,
}

struct Frame {
    tree: ObjectId,
    entries: Vec<Entry>,
    /// The memory of `entries`.
    bytes: usize,
    next: usize,
    /// The trees before this position are warm.
    warm: usize,
    /// The path of the directory with `/` at its end. Empty for the root.
    prefix: Vec<u8>,
    files_before: usize,
}

/// Gives the first `entries` files after `after`. A page can have fewer files if their
/// paths are very long. A missing or damaged tree is an error, never a shorter list.
pub fn list_files<O: ListObjects>(
    objects: &O,
    request: &ListRequest,
    stop: &StopSignal,
) -> Result<FilePage, ListError> {
    stop.check()?;
    // Only a header proves an absence.
    let header = objects.try_header(&request.commit).map_err(GitError::Gix)?;
    if header.is_none_or(|h| h.kind != Kind::Commit) {
        return Err(ListError::NoCommit);
    }
    let mut buffer = Vec::new();
    let commit = find(objects, &request.commit, &mut buffer)?;
    let mut tree = CommitRefIter::from_bytes(commit.data, request.commit.kind())
        .tree_id()
        .map_err(|e| GitError::Gix(Box::new(e)))?;
    let mut prefix = request.directory.clone();
    if !prefix.is_empty() {
        for name in request.directory.split(|b| *b == b'/') {
            stop.check()?;
            let (entries, _) = read_tree(objects, tree, &mut buffer, MAX_OPEN_BYTES)?;
            tree = entries
                .into_iter()
                .find(|e| e.kind == EntryKind::Tree && e.name == name)
                .ok_or(ListError::NoDirectory)?
                .id;
        }
        prefix.push(b'/');
    }
    let mut page = walk(objects, request, tree, prefix, stop)?;
    add_sizes(objects, &mut page.files, stop)?;
    Ok(page)
}

fn walk<O: ListObjects>(
    objects: &O,
    request: &ListRequest,
    tree: ObjectId,
    prefix: Vec<u8>,
    stop: &StopSignal,
) -> Result<FilePage, GitError> {
    let after = request.after.as_deref();
    let mut buffer = Vec::new();
    let mut files: Vec<ListedFile> = Vec::new();
    let mut path_bytes = 0;
    // Trees that contain only trees can make a very large number of paths without a file.
    let mut without_files = HashSet::new();
    let (entries, mut open_bytes) = read_tree(objects, tree, &mut buffer, MAX_OPEN_BYTES)?;
    let mut stack = vec![Frame {
        entries,
        bytes: open_bytes,
        tree,
        next: 0,
        warm: 0,
        prefix,
        files_before: 0,
    }];
    while let Some(frame) = stack.last_mut() {
        stop.check()?;
        let Some(entry) = frame.entries.get(frame.next) else {
            // The walk skipped files only below a directory of `after`.
            let complete = after.is_none_or(|a| !a.starts_with(&frame.prefix));
            if complete && files.len() == frame.files_before {
                without_files.insert(frame.tree);
            }
            open_bytes -= frame.bytes;
            stack.pop();
            continue;
        };
        let position = frame.next;
        frame.next += 1;
        let mut path = [frame.prefix.as_slice(), &entry.name].concat();
        if path.len() > MAX_PATH_BYTES {
            let text = format!("a path in tree {} is too long", frame.tree);
            return Err(GitError::InvalidInput(text));
        }
        if entry.kind != EntryKind::Tree {
            if after.is_some_and(|a| path.as_slice() <= a) {
                continue;
            }
            // This file only shows that there is a next page.
            if files.len() >= request.entries || path_bytes >= MAX_PAGE_PATH_BYTES {
                return Ok(FilePage { files, more: true });
            }
            path_bytes += path.len();
            files.push(ListedFile {
                path,
                kind: entry.kind,
                id: entry.id,
                size: None,
            });
            continue;
        }
        path.push(b'/');
        let id = entry.id;
        if without_files.contains(&id) || is_before(&path, after) {
            continue;
        }
        if position >= frame.warm {
            let count = LOOK_AHEAD.min(request.entries.saturating_sub(files.len()));
            let trees = look_ahead(frame, position, count, &without_files, after);
            if trees.len() > 1 {
                objects.warm(&trees);
            }
        }
        let free = MAX_OPEN_BYTES - open_bytes;
        let (entries, bytes) = read_tree(objects, id, &mut buffer, free)?;
        open_bytes += bytes;
        stack.push(Frame {
            entries,
            bytes,
            tree: id,
            next: 0,
            warm: 0,
            prefix: path,
            files_before: files.len(),
        });
    }
    Ok(FilePage { files, more: false })
}

/// Whether each path below `directory`, which has `/` at its end, is before `after`.
fn is_before(directory: &[u8], after: Option<&[u8]>) -> bool {
    after.is_some_and(|a| directory < a && !a.starts_with(directory))
}

/// The next trees of `frame` that the walk will read, at most `count` but at least the one
/// at `start`.
fn look_ahead(
    frame: &mut Frame,
    start: usize,
    count: usize,
    without_files: &HashSet<ObjectId>,
    after: Option<&[u8]>,
) -> Vec<ObjectId> {
    let mut trees = Vec::new();
    frame.warm = start;
    for entry in frame.entries.iter().skip(start) {
        if trees.len() >= count.max(1) {
            break;
        }
        frame.warm += 1;
        if entry.kind != EntryKind::Tree || without_files.contains(&entry.id) {
            continue;
        }
        let path = [frame.prefix.as_slice(), &entry.name, b"/"].concat();
        if !is_before(&path, after) {
            trees.push(entry.id);
        }
    }
    trees
}

/// The entries of a tree and their memory, which can be at most `free` bytes. The entries
/// must be strictly sorted: the pages need this sequence.
fn read_tree<O: Objects>(
    objects: &O,
    id: ObjectId,
    buffer: &mut Vec<u8>,
    free: usize,
) -> Result<(Vec<Entry>, usize), GitError> {
    // Git also accepts a repository without this object.
    if id.is_empty_tree() {
        return Ok((Vec::new(), 0));
    }
    let damaged = || GitError::InvalidInput(format!("tree {id} is damaged"));
    let data = find(objects, &id, buffer)?;
    if data.kind != Kind::Tree {
        return Err(damaged());
    }
    let mut entries = Vec::new();
    let mut bytes = 0;
    let mut last: Vec<u8> = Vec::new();
    for entry in TreeRefIter::from_bytes(data.data, id.kind()) {
        let entry = entry.map_err(|_| damaged())?;
        let kind = entry.mode.kind();
        let name = entry.filename.to_vec();
        let mut key = name.clone();
        if kind == EntryKind::Tree {
            key.push(b'/');
        }
        if name.is_empty() || name.contains(&b'/') || key <= last {
            return Err(damaged());
        }
        last = key;
        bytes += size_of::<Entry>() + name.len();
        if bytes > free {
            let limit = MAX_OPEN_BYTES / (1024 * 1024);
            let text = format!("tree {id} and the trees above it need more than {limit} MiB");
            return Err(GitError::InvalidInput(text));
        }
        entries.push(Entry {
            name,
            kind,
            id: entry.oid.to_owned(),
        });
    }
    entries.shrink_to_fit();
    Ok((entries, bytes))
}

fn add_sizes<O: ListObjects>(
    objects: &O,
    files: &mut [ListedFile],
    stop: &StopSignal,
) -> Result<(), GitError> {
    let mut seen = HashSet::new();
    let ids: Vec<ObjectId> = files
        .iter()
        .filter(|f| f.kind != EntryKind::Commit && seen.insert(f.id))
        .map(|f| f.id)
        .collect();
    let mut sizes = HashMap::with_capacity(ids.len());
    for (id, header) in ids.iter().zip(objects.headers(&ids, stop)?) {
        let Some(header) = header else { continue };
        if header.kind != Kind::Blob {
            return Err(GitError::InvalidInput(format!("object {id} is not a blob")));
        }
        sizes.insert(*id, header.size);
    }
    for file in files.iter_mut().filter(|f| f.kind != EntryKind::Commit) {
        file.size = sizes.get(&file.id).copied();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::stop::stoppable;

    const HASH: gix_hash::Kind = gix_hash::Kind::Sha1;

    /// Objects in memory. It records each read of a tree and each call of `warm`.
    #[derive(Default)]
    struct Source {
        objects: HashMap<ObjectId, (Kind, Vec<u8>)>,
        trees: Mutex<Vec<ObjectId>>,
        warm: Mutex<Vec<usize>>,
        /// A read of a tree ends after this time.
        slow_until: Option<Instant>,
    }

    impl gix_object::Find for Source {
        fn try_find<'b>(
            &self,
            id: &gix_hash::oid,
            buffer: &'b mut Vec<u8>,
        ) -> Result<Option<gix_object::Data<'b>>, gix_object::find::Error> {
            let Some((kind, data)) = self.objects.get(id) else {
                return Ok(None);
            };
            if *kind == Kind::Tree {
                self.trees.lock().unwrap().push(id.to_owned());
                if let Some(end) = self.slow_until {
                    std::thread::sleep(end.saturating_duration_since(Instant::now()));
                }
            }
            buffer.clone_from(data);
            Ok(Some(gix_object::Data {
                kind: *kind,
                object_hash: HASH,
                data: buffer,
            }))
        }
    }

    impl gix_object::FindHeader for Source {
        fn try_header(
            &self,
            id: &gix_hash::oid,
        ) -> Result<Option<Header>, gix_object::find::Error> {
            Ok(self.objects.get(id).map(|(kind, data)| Header {
                kind: *kind,
                size: data.len() as u64,
            }))
        }
    }

    impl ListObjects for Source {
        fn warm(&self, trees: &[ObjectId]) {
            self.warm.lock().unwrap().push(trees.len());
        }
    }

    impl Source {
        fn add(&mut self, kind: Kind, data: Vec<u8>) -> ObjectId {
            let id = gix_object::compute_hash(HASH, kind, &data).unwrap();
            self.objects.insert(id, (kind, data));
            id
        }

        fn blob(&mut self, text: &str) -> ObjectId {
            self.add(Kind::Blob, text.into())
        }

        /// In the given sequence, also if it is wrong.
        fn tree(&mut self, entries: &[(&str, &str, ObjectId)]) -> ObjectId {
            let mut data = Vec::new();
            for (mode, name, id) in entries {
                data.extend_from_slice(format!("{mode} {name}\0").as_bytes());
                data.extend_from_slice(id.as_slice());
            }
            self.add(Kind::Tree, data)
        }

        fn commit(&mut self, tree: ObjectId) -> ObjectId {
            let who = "a <a@example.com> 1 +0000";
            let text = format!("tree {tree}\nauthor {who}\ncommitter {who}\n\nm\n");
            self.add(Kind::Commit, text.into())
        }

        /// The IDs of the trees since the last call, and the sizes of the calls of `warm`.
        fn reads(&self) -> (Vec<ObjectId>, Vec<usize>) {
            let trees = std::mem::take(&mut *self.trees.lock().unwrap());
            (trees, std::mem::take(&mut *self.warm.lock().unwrap()))
        }
    }

    fn request(commit: ObjectId, entries: usize, after: Option<&str>) -> ListRequest {
        ListRequest {
            commit,
            directory: Vec::new(),
            after: after.map(Into::into),
            entries,
        }
    }

    async fn list(source: &Arc<Source>, request: ListRequest) -> Result<FilePage, ListError> {
        let source = Arc::clone(source);
        // A walk without an end must fail its test.
        let end = Some(Instant::now() + Duration::from_secs(20));
        stoppable(end, move |stop| list_files(&*source, &request, stop)).await
    }

    fn paths(page: &FilePage) -> Vec<&str> {
        let paths = page.files.iter();
        paths
            .map(|f| std::str::from_utf8(&f.path).unwrap())
            .collect()
    }

    #[tokio::test]
    async fn the_pages_are_in_the_byte_order_of_the_paths() {
        let mut source = Source::default();
        let blob = source.blob("text");
        let inner = source.tree(&[("100644", "b", blob)]);
        let root = source.tree(&[
            ("100644", "a-b", blob),
            ("100644", "a.h", blob),
            ("40000", "a", inner),
            ("100644", "a0", blob),
        ]);
        let commit = source.commit(root);
        let source = Arc::new(source);
        let all = ["a-b", "a.h", "a/b", "a0"];
        for n in 1..=4 {
            for start in 0..=all.len() {
                let after = start.checked_sub(1).map(|i| all[i]);
                let page = list(&source, request(commit, n, after)).await.unwrap();
                let end = all.len().min(start + n);
                assert_eq!(paths(&page), all[start..end], "n {n}, start {start}");
                assert_eq!(page.more, end < all.len(), "n {n}, start {start}");
                assert!(page.files.iter().all(|f| f.size == Some(4)));
            }
        }
        // The start does not need to be a file of the commit.
        for (after, rest) in [("a", 0), ("a/", 2), ("a/a", 2), ("a/c", 3), ("b", 4)] {
            let page = list(&source, request(commit, 9, Some(after)))
                .await
                .unwrap();
            assert_eq!(paths(&page), all[rest..], "after {after}");
        }
    }

    #[tokio::test]
    async fn a_shorter_page_reads_fewer_trees() {
        let mut source = Source::default();
        let mut directories = Vec::new();
        for d in 0..60 {
            let blob = source.blob(&format!("text {d}"));
            let names: Vec<String> = (0..7).map(|f| format!("f{f}")).collect();
            let files: Vec<_> = names.iter().map(|n| ("100644", n.as_str(), blob)).collect();
            directories.push((format!("d{d:02}"), source.tree(&files)));
        }
        let entries: Vec<_> = directories
            .iter()
            .map(|(name, id)| ("40000", name.as_str(), *id))
            .collect();
        let root = source.tree(&entries);
        let commit = source.commit(root);
        let source = Arc::new(source);
        // One file more than the page has decides if there is a next page.
        for (n, trees, warm) in [(1, 2, vec![]), (7, 3, vec![7]), (400, 59, vec![32, 28])] {
            let page = list(&source, request(commit, n, None)).await.unwrap();
            assert_eq!((page.files.len(), page.more), (n, true));
            let reads = source.reads();
            assert_eq!((reads.0.len(), reads.1), (trees, warm), "n {n}");
        }
        let page = list(&source, request(commit, 400, Some("d59/f5")))
            .await
            .unwrap();
        assert_eq!((paths(&page), page.more), (vec!["d59/f6"], false));
        assert_eq!(source.reads(), (vec![root, directories[59].1], vec![]));
    }

    #[tokio::test]
    async fn trees_without_files_are_read_one_time() {
        let mut source = Source::default();
        let mut tree = ObjectId::empty_tree(HASH);
        for _ in 0..40 {
            tree = source.tree(&[("40000", "a", tree), ("40000", "b", tree)]);
        }
        let commit = source.commit(tree);
        let source = Arc::new(source);
        let page = list(&source, request(commit, 1, None)).await.unwrap();
        assert_eq!((page.files.len(), page.more), (0, false));
        assert_eq!(source.reads().0.len(), 40);
    }

    #[tokio::test]
    async fn a_tree_that_a_page_skipped_is_listed_at_its_next_path() {
        let mut source = Source::default();
        let blob = source.blob("text");
        let inner = source.tree(&[("100644", "f", blob)]);
        let root = source.tree(&[("40000", "a", inner), ("40000", "b", inner)]);
        let commit = source.commit(root);
        let page = list(&Arc::new(source), request(commit, 9, Some("a/f"))).await;
        assert_eq!(paths(&page.unwrap()), ["b/f"]);
    }

    /// Directories without a file, each with 700 long names. `nested` puts each one into the
    /// next one.
    fn wide_directories(source: &mut Source, count: usize, nested: bool) -> ObjectId {
        let empty = ObjectId::empty_tree(HASH);
        let mut directories: Vec<(String, ObjectId)> = Vec::new();
        for d in 0..count {
            let names: Vec<String> = (0..700).map(|n| format!("n{d:03}{n:0996}")).collect();
            let inner = directories.last().filter(|_| nested);
            let inner = inner.map(|(_, id)| ("40000", "a", *id));
            let names = names.iter().map(|n| ("40000", n.as_str(), empty));
            let entries: Vec<_> = inner.into_iter().chain(names).collect();
            directories.push((format!("d{d:03}"), source.tree(&entries)));
        }
        if nested {
            return directories.last().unwrap().1;
        }
        let entries = directories.iter().map(|(n, id)| ("40000", n.as_str(), *id));
        source.tree(&entries.collect::<Vec<_>>())
    }

    #[tokio::test]
    async fn the_open_directories_have_a_memory_limit() {
        // Only the directories that are open at the same time count.
        for (count, nested, fits) in [(60, true, true), (100, true, false), (100, false, true)] {
            let mut source = Source::default();
            let root = wide_directories(&mut source, count, nested);
            let commit = source.commit(root);
            let result = list(&Arc::new(source), request(commit, 1, None)).await;
            if fits {
                let page = result.unwrap();
                assert_eq!((page.files.len(), page.more), (0, false), "{count}");
            } else {
                let Err(ListError::Git(GitError::InvalidInput(text))) = result else {
                    panic!("{result:?}");
                };
                assert!(text.contains("64 MiB"), "{text}");
            }
        }
    }

    #[tokio::test]
    async fn one_directory_can_have_100_000_files() {
        let mut source = Source::default();
        let blob = source.blob("text");
        let names: Vec<String> = (0..100_000).map(|f| format!("file-{f:06}.txt")).collect();
        let files: Vec<_> = names.iter().map(|n| ("100644", n.as_str(), blob)).collect();
        let root = source.tree(&files);
        let commit = source.commit(root);
        let page = list(&Arc::new(source), request(commit, 200_000, None)).await;
        assert_eq!(paths(&page.unwrap()), names);
    }

    #[tokio::test]
    async fn a_damaged_tree_and_a_very_long_path_are_errors() {
        let mut source = Source::default();
        let blob = source.blob("text");
        let long = "n".repeat(MAX_PATH_BYTES + 1);
        let file = |name| ("100644", name, blob);
        let inner = source.tree(&[file("b")]);
        for entries in [
            vec![file("b"), file("a")],
            vec![file("a"), file("a")],
            // Git sorts the directory `a` after `a.h`.
            vec![("40000", "a", inner), file("a.h")],
            vec![file("a/b")],
            vec![file("")],
            vec![file(&long)],
            // The ID of a blob as the ID of a directory.
            vec![("40000", "a", blob)],
            // The ID of a tree as the ID of a file.
            vec![file("a"), ("100644", "b", inner)],
        ] {
            let tree = source.tree(&entries);
            let commit = source.commit(tree);
            let shared = Arc::new(std::mem::take(&mut source));
            let result = list(&shared, request(commit, 9, None)).await;
            let found = matches!(result, Err(ListError::Git(GitError::InvalidInput(_))));
            assert!(found, "{:?}: {result:?}", entries[0].1.get(..9));
            source = Arc::into_inner(shared).unwrap();
        }
    }

    #[tokio::test]
    async fn long_paths_end_a_page_early() {
        let mut source = Source::default();
        let blob = source.blob("text");
        let names: Vec<String> = (0..1100).map(|f| format!("f{f:04}")).collect();
        let files: Vec<_> = names.iter().map(|n| ("100644", n.as_str(), blob)).collect();
        let inner = source.tree(&files);
        let directory = "d".repeat(8000);
        let root = source.tree(&[("40000", &directory, inner)]);
        let commit = source.commit(root);
        let source = Arc::new(source);
        let first = list(&source, request(commit, 5000, None)).await.unwrap();
        assert!(first.more);
        let bytes: usize = first.files.iter().map(|f| f.path.len()).sum();
        assert!((MAX_PAGE_PATH_BYTES..MAX_PAGE_PATH_BYTES + MAX_PATH_BYTES).contains(&bytes));
        let last = paths(&first).last().copied();
        let second = list(&source, request(commit, 5000, last)).await.unwrap();
        assert!(!second.more);
        assert_eq!(first.files.len() + second.files.len(), names.len());
    }

    #[tokio::test]
    async fn an_absent_object_is_no_short_list() {
        let mut source = Source::default();
        let blob = source.blob("text");
        let absent = ObjectId::from_hex(&[b'1'; 40]).unwrap();
        let inner = source.tree(&[("40000", "gone", absent)]);
        let root = source.tree(&[
            ("100644", "a", blob),
            ("100644", "b", absent),
            ("40000", "d", inner),
            ("160000", "module", absent),
        ]);
        let commit = source.commit(root);
        let source = Arc::new(source);
        let below = |commit, directory: &str, entries| ListRequest {
            commit,
            directory: directory.into(),
            after: None,
            entries,
        };

        for directory in ["", "d", "d/gone", "d/gone/x"] {
            let result = list(&source, below(commit, directory, 9)).await;
            let missing = matches!(result, Err(ListError::Git(GitError::MissingObject { .. })));
            assert!(missing, "{directory}: {result:?}");
        }
        for directory in ["x", "a", "a/x", "module", "d/x", "d//gone"] {
            let result = list(&source, below(commit, directory, 9)).await;
            let none = matches!(result, Err(ListError::NoDirectory));
            assert!(none, "{directory}: {result:?}");
        }
        for id in [absent, root, blob] {
            let result = list(&source, below(id, "", 9)).await;
            assert!(matches!(result, Err(ListError::NoCommit)), "{id}");
        }
        // The page ends before the absent directory. An absent blob has no size.
        let page = list(&source, below(commit, "", 1)).await.unwrap();
        assert_eq!(page.files[0].size, Some(4));
        let page = list(&source, request(commit, 1, Some("a"))).await;
        assert!(page.is_err(), "the next file is behind an absent directory");
        let page = list(&source, request(commit, 9, Some("d0"))).await.unwrap();
        assert_eq!((paths(&page), page.files[0].size), (vec!["module"], None));
    }

    #[tokio::test]
    async fn an_absent_blob_has_no_size() {
        let mut source = Source::default();
        let absent = ObjectId::from_hex(&[b'1'; 40]).unwrap();
        let root = source.tree(&[("100644", "a", absent)]);
        let commit = source.commit(root);
        let page = list(&Arc::new(source), request(commit, 9, None)).await;
        assert_eq!(page.unwrap().files[0].size, None);
    }

    #[tokio::test]
    async fn the_time_limit_ends_a_list() {
        let mut source = Source::default();
        let commit = source.commit(ObjectId::empty_tree(HASH));
        let past = Instant::now().checked_sub(Duration::from_secs(1));
        let work = move |stop: &StopSignal| list_files(&source, &request(commit, 1, None), stop);
        let late = stoppable(past, work).await;
        assert!(matches!(late, Err(ListError::Git(GitError::TimeLimit))));

        // The time ends during the walk. The list has no blob, so it reads no header.
        let mut source = Source::default();
        let module = ObjectId::from_hex(&[b'1'; 40]).unwrap();
        let root = source.tree(&[("160000", "module", module)]);
        let commit = source.commit(root);
        let end = Instant::now() + Duration::from_millis(200);
        source.slow_until = Some(end + Duration::from_millis(1));
        let work = move |stop: &StopSignal| list_files(&source, &request(commit, 1, None), stop);
        let late = stoppable(Some(end), work).await;
        assert!(matches!(late, Err(ListError::Git(GitError::TimeLimit))));
    }
}
