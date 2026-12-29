//! Persistent local state for a `RepoHandle`, stored in the repo dir so restarts
//! skip already-applied log entries.

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::WalError;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RepoState {
    /// Opaque version string of the last manifest we applied.
    pub manifest_version: Option<String>,
    /// Last applied log entry sequence.
    pub applied_seq: u64,
    /// Manifest revision (diagnostics).
    pub revision: u64,
    /// Manifest revision whose live pack set (`Manifest.packs`) is fully
    /// installed locally. `!= revision` means refs were applied (refs-first
    /// sync) but packs still need reconciling before serving objects.
    #[serde(default)]
    pub packs_revision: u64,
    /// Pack checksums superseded by COMPACT entries that were applied at the
    /// refs level only; removed locally on the next full (packs) sync.
    #[serde(default)]
    pub pending_pack_removals: Vec<String>,
    /// Tier-2 packs served **remotely** on this instance (Serve level without a
    /// store mount on a pack set that does not fit): only their commit-graph
    /// layer is local; data comes through the remote reader (gix engine with
    /// an object faulter). Counted as "installed" by the pack reconciler.
    #[serde(default)]
    pub remote_served: Vec<String>,
    /// The cache cleanup removed the local packs (D59). Set before the first
    /// removal and cleared by the reconcile that installs the packs again, so
    /// a stop between the two never reads as a complete pack set.
    #[serde(default)]
    pub packs_evicted: bool,
}

impl RepoState {
    /// True when the local pack set matches the applied manifest. Never true
    /// for an evicted repository: each lane that carries readiness forward
    /// asks here first, so none of them can make it ready without its packs.
    pub fn packs_ready(&self) -> bool {
        !self.packs_evicted
            && self.packs_revision == self.revision
            && self.pending_pack_removals.is_empty()
    }
}

impl RepoState {}

const STATE_FILE: &str = "walgit-state.json";

pub fn state_path(repo_dir: &Path) -> std::path::PathBuf {
    repo_dir.join(STATE_FILE)
}

pub fn load_state(repo_dir: &Path) -> RepoState {
    let path = state_path(repo_dir);
    match std::fs::read_to_string(&path) {
        Ok(text) => serde_json::from_str(&text).unwrap_or_default(),
        Err(_) => RepoState::default(),
    }
}

fn staged_path(repo_dir: &Path) -> std::path::PathBuf {
    state_path(repo_dir).with_extension("json.tmp")
}

/// Only for a directory without an open handle. All others use `RepoHandle::save_state`.
pub fn save_state(repo_dir: &Path, state: &RepoState) -> Result<(), WalError> {
    stage_state(repo_dir, state)?;
    commit_state(repo_dir)
}

/// Write the temporary file. All writers of a directory share its name.
pub(crate) fn stage_state(repo_dir: &Path, state: &RepoState) -> Result<(), WalError> {
    let text = serde_json::to_string_pretty(state).map_err(|e| WalError::Corrupt(e.to_string()))?;
    std::fs::write(staged_path(repo_dir), text)?;
    Ok(())
}

/// Put the file of `stage_state` in the place of the state file.
pub(crate) fn commit_state(repo_dir: &Path) -> Result<(), WalError> {
    std::fs::rename(staged_path(repo_dir), state_path(repo_dir))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_evicted_repository_is_never_ready() {
        let ready = RepoState {
            revision: 3,
            packs_revision: 3,
            ..Default::default()
        };
        // A file from before this field.
        let mut old = serde_json::to_value(&ready).unwrap();
        let removed = old.as_object_mut().unwrap().remove("packs_evicted");
        assert_eq!(removed, Some(false.into()));
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(state_path(dir.path()), old.to_string()).unwrap();
        let loaded = load_state(dir.path());
        // The revision shows that the file was read and not replaced by a default.
        assert_eq!(loaded.revision, 3);
        assert!(!loaded.packs_evicted && loaded.packs_ready());

        let evicted = RepoState {
            packs_evicted: true,
            ..ready
        };
        assert!(!evicted.packs_ready());
        save_state(dir.path(), &evicted).unwrap();
        assert!(load_state(dir.path()).packs_evicted);
    }
}
