//! Which of the given commits the given tips reach.
//!
//! The walk goes from the tips to the parents. A commit is "not reached" only after a walk
//! without an error, so each unreadable or missing object ends the walk with an error.

use std::collections::{BinaryHeap, HashSet};
use std::path::Path;

use gix::commitgraph::{File, Graph};
use gix_hash::ObjectId;
use gix_object::{CommitRefIter, Find, FindHeader, Kind, TagRefIter};
use walgit_proto::v1::{PackKind, PackRef};

use crate::object_links::verified_index;
use crate::stop::StopSignal;
use crate::{GitError, LocalRepo};

/// The same limit as for the tips of a push.
const MAX_TAG_DEPTH: usize = 64;

/// The objects of one repository. [`FindHeader`] gives `None` only for an object that is
/// proven to be absent.
pub trait Objects: Find + FindHeader {}
impl<T: Find + FindHeader> Objects for T {}

/// The object database of the host, and the indexes of the packs that it must have.
/// The database alone skips a pack that it cannot open.
pub struct LocalObjects<'a> {
    odb: gix::OdbHandle,
    repo: &'a LocalRepo,
    packs: &'a [PackRef],
    indexes: std::cell::OnceCell<Vec<gix_pack::index::File>>,
}

impl<'a> LocalObjects<'a> {
    pub fn new(repo: &'a LocalRepo, packs: &'a [PackRef]) -> Result<Self, GitError> {
        let mut odb = repo.gix().objects;
        // A push can send a replacement ref. It must not change the history.
        odb.ignore_replacements = true;
        // The first miss reads the pack directory. Later misses must not.
        odb.try_header(&ObjectId::null(repo.object_format().kind()))
            .map_err(GitError::Gix)?;
        odb.refresh_never();
        Ok(Self {
            odb,
            repo,
            packs,
            indexes: std::cell::OnceCell::new(),
        })
    }

    fn indexes(&self) -> Result<&[gix_pack::index::File], GitError> {
        if let Some(open) = self.indexes.get() {
            return Ok(open);
        }
        let mut open = Vec::with_capacity(self.packs.len());
        for pack in self.packs.iter().filter(|p| !redundant(p)) {
            let id = ObjectId::from_hex(pack.checksum.as_bytes())
                .map_err(|e| GitError::Gix(Box::new(e)))?;
            let path = self.repo.pack_path(&id).with_extension("idx");
            open.push(verified_index(&path, pack, id.kind())?);
        }
        Ok(self.indexes.get_or_init(|| open))
    }
}

/// A second copy of the history of other packs. It can be absent on a healthy host.
pub fn redundant(pack: &PackRef) -> bool {
    pack.kind == PackKind::History as i32
        && pack.pack_groups.is_empty()
        && !pack.derived_from.is_empty()
}

impl Find for LocalObjects<'_> {
    fn try_find<'b>(
        &self,
        id: &gix_hash::oid,
        buffer: &'b mut Vec<u8>,
    ) -> Result<Option<gix_object::Data<'b>>, gix_object::find::Error> {
        Find::try_find(&self.odb, id, buffer)
    }
}

impl FindHeader for LocalObjects<'_> {
    fn try_header(
        &self,
        id: &gix_hash::oid,
    ) -> Result<Option<gix_object::Header>, gix_object::find::Error> {
        if let Some(header) = FindHeader::try_header(&self.odb, id)? {
            return Ok(Some(header));
        }
        if self.indexes()?.iter().any(|i| i.lookup(id).is_some()) {
            // An index has the object, but its pack is not readable.
            return Err(Box::new(missing(id)));
        }
        Ok(None)
    }
}

/// Compares the hash of an object with its ID. A pack has no checksum for the type and the
/// delta base of an entry.
pub fn verify(id: &gix_hash::oid, kind: Kind, data: &[u8]) -> Result<(), GitError> {
    let hash =
        gix_object::compute_hash(id.kind(), kind, data).map_err(|e| GitError::Gix(Box::new(e)))?;
    if hash.as_ref() != id {
        return Err(GitError::InvalidInput(format!("object {id} is damaged")));
    }
    Ok(())
}

/// Reads an object and compares its hash with its ID.
pub(crate) fn find<'b, O: Objects>(
    objects: &O,
    id: &gix_hash::oid,
    buffer: &'b mut Vec<u8>,
) -> Result<gix_object::Data<'b>, GitError> {
    let data = objects.try_find(id, buffer).map_err(GitError::Gix)?;
    let data = data.ok_or_else(|| missing(id))?;
    verify(id, data.kind, data.data)?;
    Ok(data)
}

fn missing(id: &gix_hash::oid) -> GitError {
    GitError::MissingObject {
        oid: id.to_hex().to_string(),
    }
}

/// The commit-graph below `objects`, or `None` if a file is absent or damaged.
pub fn verified_graph(objects: &Path) -> Option<Graph> {
    let info = objects.join("info");
    let one = info.join("commit-graph");
    let paths = if one.exists() {
        vec![one]
    } else {
        let dir = info.join("commit-graphs");
        let chain = std::fs::read_to_string(dir.join("commit-graph-chain")).ok()?;
        let name = |id: &str| dir.join(format!("graph-{id}.graph"));
        chain.lines().map(name).collect()
    };
    let mut files = Vec::with_capacity(paths.len());
    for path in paths {
        let file = File::at(&path).ok()?;
        file.verify_checksum().ok()?;
        files.push(file);
    }
    Graph::new(files).ok()
}

struct Commit {
    /// `None` for a commit outside the commit-graph, or for a graph without generations.
    generation: Option<u32>,
    seconds: i64,
    parents: Vec<ObjectId>,
}

struct Walk<'a, O> {
    objects: &'a O,
    graph: Option<&'a Graph>,
    /// No commit of the graph with a lower generation can reach a wanted commit.
    floor: u32,
    seen: HashSet<ObjectId>,
    /// The newest commit first. The sequence changes only the time of the walk.
    next: BinaryHeap<(i64, ObjectId, Vec<ObjectId>)>,
    buffer: Vec<u8>,
}

/// Gives the commits of `given` that a tip reaches. A tip counts as reached. An ID that is
/// absent, or that is not a commit, is not reached.
pub fn reached<O: Objects>(
    objects: &O,
    graph: Option<&Graph>,
    tips: &[ObjectId],
    given: &[ObjectId],
    stop: &StopSignal,
) -> Result<HashSet<ObjectId>, GitError> {
    let mut wanted = HashSet::new();
    for id in given {
        stop.check()?;
        // The type in a header has no checksum, so only the absence counts here.
        if objects.try_header(id).map_err(GitError::Gix)?.is_some() {
            wanted.insert(*id);
        }
    }
    let mut reached = HashSet::new();
    let mut buffer = Vec::new();
    for tip in tips {
        stop.check()?;
        // A ref can point to a tag, a tree or a blob, which is never a reached commit.
        if wanted.remove(tip) && find(objects, tip, &mut buffer)?.kind == Kind::Commit {
            reached.insert(*tip);
        }
    }
    if wanted.is_empty() {
        return Ok(reached);
    }
    let floor = wanted
        .iter()
        .filter_map(|id| graph?.commit_by_id(id))
        .map(|commit| commit.generation())
        .min()
        // The graph has all ancestors of its commits, so it cannot reach one outside.
        .unwrap_or(u32::MAX);
    let mut walk = Walk {
        objects,
        graph,
        floor,
        seen: HashSet::new(),
        next: BinaryHeap::new(),
        buffer,
    };
    for tip in tips {
        stop.check()?;
        if let Some(id) = walk.peel(*tip)? {
            walk.add(id)?;
        }
    }
    while let Some((_, id, parents)) = walk.next.pop() {
        stop.check()?;
        if wanted.remove(&id) {
            reached.insert(id);
            if wanted.is_empty() {
                break;
            }
        }
        for parent in parents {
            walk.add(parent)?;
        }
    }
    Ok(reached)
}

impl<O: Objects> Walk<'_, O> {
    fn add(&mut self, id: ObjectId) -> Result<(), GitError> {
        if !self.seen.insert(id) {
            return Ok(());
        }
        let commit = self.read(id)?;
        if commit.generation.is_none_or(|g| g >= self.floor) {
            self.next.push((commit.seconds, id, commit.parents));
        }
        Ok(())
    }

    fn read(&mut self, id: ObjectId) -> Result<Commit, GitError> {
        if let Some((graph, commit)) = self.graph.and_then(|g| Some((g, g.commit_by_id(id)?))) {
            let mut parents = Vec::new();
            for position in commit.iter_parents() {
                let position = position.map_err(|e| GitError::Gix(Box::new(e)))?;
                parents.push(graph.id_at(position).to_owned());
            }
            return Ok(Commit {
                generation: Some(commit.generation()).filter(|g| *g != 0),
                seconds: i64::try_from(commit.committer_timestamp()).unwrap_or(i64::MAX),
                parents,
            });
        }
        let data = find(self.objects, &id, &mut self.buffer)?;
        if data.kind != Kind::Commit {
            return Err(GitError::InvalidInput(format!("{id} is not a commit")));
        }
        let mut parents = Vec::new();
        let mut seconds = 0;
        let lines = data.data.split(|byte| *byte == b'\n').skip(1);
        let parent_lines = lines.take_while(|l| l.starts_with(b"parent ")).count();
        // `parent_ids` hides a parse error, so each field is examined here.
        let tokens = CommitRefIter::from_bytes(data.data, id.kind());
        for (line, token) in tokens.enumerate() {
            use gix_object::commit::ref_iter::Token;
            let token = match token {
                Ok(token) => token,
                // The tree and all parents are known. The date changes only the sequence.
                Err(_) if line > parent_lines => break,
                Err(e) => return Err(GitError::Gix(Box::new(e))),
            };
            match token {
                Token::Parent { id } => parents.push(id),
                Token::Committer { signature } => {
                    seconds = signature.seconds();
                    break;
                }
                _ => {}
            }
        }
        Ok(Commit {
            generation: None,
            seconds,
            parents,
        })
    }

    /// The commit of a tip, or `None` if the tip leads to a tree or a blob.
    fn peel(&mut self, mut id: ObjectId) -> Result<Option<ObjectId>, GitError> {
        for _ in 0..MAX_TAG_DEPTH {
            if self.graph.is_some_and(|g| g.lookup(id).is_some()) {
                return Ok(Some(id));
            }
            let data = find(self.objects, &id, &mut self.buffer)?;
            match data.kind {
                Kind::Commit => return Ok(Some(id)),
                Kind::Tree | Kind::Blob => return Ok(None),
                Kind::Tag => {}
            }
            id = TagRefIter::from_bytes(data.data, id.kind())
                .target_id()
                .map_err(|e| GitError::Gix(Box::new(e)))?;
        }
        Err(GitError::InvalidInput(format!(
            "tag chain too deep at {id}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verify_finds_changed_bytes_and_another_kind() {
        let id = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Blob, b"text").unwrap();
        assert!(verify(&id, Kind::Blob, b"text").is_ok());
        assert!(verify(&id, Kind::Blob, b"tExt").is_err());
        assert!(verify(&id, Kind::Tree, b"text").is_err());
    }
}
