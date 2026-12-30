//! Error types for the WAL crate.

use thiserror::Error;
use walgit_git::GitError;
use walgit_store::StoreError;

/// Coordination-layer error. Re-exported from `walgit_store::coord`.
pub use walgit_store::coord::CoordError;

/// WAL-level error.
#[derive(Debug, Error)]
pub enum WalError {
    #[error("repository not found")]
    NotFound,
    #[error("repository already exists")]
    AlreadyExists,
    /// The name has another repository now. The next `Registry::open` gives it.
    #[error("the repository was deleted and created again; retry")]
    Replaced,
    /// A delete named a storage ID that is not the one of the live repository.
    #[error("the repository has another storage ID")]
    StorageMismatch,
    #[error("ref conflict on {name}: expected {expected}, got {actual}")]
    RefConflict {
        name: String,
        expected: String,
        actual: String,
    },
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Coord(#[from] CoordError),
    #[error(transparent)]
    Git(#[from] GitError),
    #[error("corrupt: {0}")]
    Corrupt(String),
    /// Input rejected by validation (settings, policy): the caller's fault, 4xx.
    #[error("rejected: {0}")]
    Invalid(String),
    #[error("retry exhausted after {attempts} attempts")]
    Retry { attempts: u32 },
    /// The CAS may have committed or may still land. Absence of evidence is
    /// not a definite rejection and must never become report-status `ng`.
    #[error("commit outcome unknown: {0}")]
    CommitUnknown(String),
    /// Another publish changed the absent-blob record or the contents rule, or the request
    /// has a pack that nobody compared with them. Nothing landed: sync, calculate again, retry.
    #[error("absent-blob record or contents rule changed; calculate the update again")]
    AbsentConflict,
    /// A ref, a range or the marks changed after the caller read the content state number.
    /// Nothing landed. Only the caller knows if its list of refs is still correct.
    #[error("the content state number changed; read it again")]
    StateChanged,
    /// The file of the unused-blob marks would be larger than its limit.
    #[error("too many unused contents for one repository")]
    TooManyMarks,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The live pack set does not fit this instance's cache (`cache.max_bytes`);
    /// refs-level operations still work, object access must go elsewhere
    /// (bundle-uri, a disk-backed backend).
    #[error(
        "repository pack set is {bytes} bytes, larger than this instance's cache limit ({max} bytes); retry on a host with enough capacity or use a bounded clone"
    )]
    TooLarge { bytes: u64, max: u64 },
}

/// Per-ref error within a publish result.
#[derive(Debug, Clone, Error)]
pub enum RefError {
    #[error("non-fast-forward")]
    NonFastForward,
    #[error("conflict: expected {expected}, got {actual}")]
    Conflict { expected: String, actual: String },
    #[error("rejected: {0}")]
    Rejected(String),
    #[error("ref missing")]
    Missing,
}

impl From<WalError> for RefError {
    fn from(e: WalError) -> Self {
        match e {
            WalError::RefConflict {
                expected, actual, ..
            } => RefError::Conflict { expected, actual },
            other => RefError::Rejected(other.to_string()),
        }
    }
}

/// The same error for one more waiter: `WalError` is not `Clone`. The variant and the text stay.
/// An inner error that cannot be copied becomes its text.
pub(crate) fn copy_error(e: &WalError) -> WalError {
    match e {
        WalError::NotFound => WalError::NotFound,
        WalError::AlreadyExists => WalError::AlreadyExists,
        WalError::Replaced => WalError::Replaced,
        WalError::StorageMismatch => WalError::StorageMismatch,
        WalError::RefConflict {
            name,
            expected,
            actual,
        } => WalError::RefConflict {
            name: name.clone(),
            expected: expected.clone(),
            actual: actual.clone(),
        },
        WalError::Store(e) => WalError::Store(copy_store(e)),
        WalError::Coord(e) => WalError::Coord(copy_coord(e)),
        WalError::Git(e) => WalError::Git(copy_git(e)),
        WalError::Corrupt(text) => WalError::Corrupt(text.clone()),
        WalError::Invalid(text) => WalError::Invalid(text.clone()),
        WalError::Retry { attempts } => WalError::Retry {
            attempts: *attempts,
        },
        WalError::CommitUnknown(text) => WalError::CommitUnknown(text.clone()),
        WalError::AbsentConflict => WalError::AbsentConflict,
        WalError::StateChanged => WalError::StateChanged,
        WalError::TooManyMarks => WalError::TooManyMarks,
        WalError::Io(e) => WalError::Io(copy_io(e)),
        WalError::TooLarge { bytes, max } => WalError::TooLarge {
            bytes: *bytes,
            max: *max,
        },
    }
}

fn copy_store(e: &StoreError) -> StoreError {
    match e {
        StoreError::NotFound { key } => StoreError::NotFound { key: key.clone() },
        StoreError::PreconditionFailed { key, current } => StoreError::PreconditionFailed {
            key: key.clone(),
            current: current.clone(),
        },
        StoreError::Conflict { key } => StoreError::Conflict { key: key.clone() },
        StoreError::Retryable(e) => StoreError::Retryable(anyhow::anyhow!("{e}")),
        StoreError::InvalidArgument(text) => StoreError::InvalidArgument(text.clone()),
        StoreError::Other(e) => StoreError::Other(anyhow::anyhow!("{e}")),
    }
}

fn copy_coord(e: &CoordError) -> CoordError {
    match e {
        CoordError::Store(e) => CoordError::Store(copy_store(e)),
        CoordError::Decode(e) => CoordError::Decode(e.clone()),
        CoordError::Aborted => CoordError::Aborted,
        CoordError::LeaseLost => CoordError::LeaseLost,
        CoordError::RetriesExhausted { key, attempts } => CoordError::RetriesExhausted {
            key: key.clone(),
            attempts: *attempts,
        },
        CoordError::Other(e) => CoordError::Other(anyhow::anyhow!("{e}")),
    }
}

fn copy_git(e: &GitError) -> GitError {
    match e {
        GitError::Io(e) => GitError::Io(copy_io(e)),
        GitError::Gix(e) => GitError::Gix(e.to_string().into()),
        GitError::Pack => GitError::Pack,
        GitError::RefConflict {
            name,
            expected,
            actual,
        } => GitError::RefConflict {
            name: name.clone(),
            expected: expected.clone(),
            actual: actual.clone(),
        },
        GitError::MissingObject { oid } => GitError::MissingObject { oid: oid.clone() },
        GitError::Fsck(text) => GitError::Fsck(text.clone()),
        GitError::Subprocess {
            cmd,
            status,
            stderr,
        } => GitError::Subprocess {
            cmd: cmd.clone(),
            status: *status,
            stderr: stderr.clone(),
        },
        GitError::InvalidInput(text) => GitError::InvalidInput(text.clone()),
        GitError::Protocol(text) => GitError::Protocol(text.clone()),
        GitError::AbsentPack { checksum } => GitError::AbsentPack {
            checksum: checksum.clone(),
        },
        GitError::TimeLimit => GitError::TimeLimit,
        GitError::RefusedConfiguration { path } => {
            GitError::RefusedConfiguration { path: path.clone() }
        }
    }
}

fn copy_io(e: &std::io::Error) -> std::io::Error {
    std::io::Error::new(e.kind(), e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::discriminant;

    fn text() -> String {
        "text".to_owned()
    }
    fn conflict() -> (String, String, String) {
        (
            "refs/heads/main".to_owned(),
            "a1".to_owned(),
            "b2".to_owned(),
        )
    }
    fn io() -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::StorageFull, "disk")
    }
    fn store_errors() -> Vec<StoreError> {
        vec![
            StoreError::NotFound { key: text() },
            StoreError::PreconditionFailed {
                key: text(),
                current: Some(walgit_store::Version::new("7")),
            },
            StoreError::Conflict { key: text() },
            StoreError::Retryable(anyhow::anyhow!("source").context("slow down")),
            StoreError::InvalidArgument(text()),
            StoreError::Other(anyhow::anyhow!("source").context("denied")),
        ]
    }
    fn coord_errors() -> Vec<CoordError> {
        let decode = <walgit_proto::v1::Manifest as prost::Message>::decode(&[0xff_u8][..]);
        let mut errors = vec![
            CoordError::Decode(decode.unwrap_err()),
            CoordError::Aborted,
            CoordError::LeaseLost,
            CoordError::RetriesExhausted {
                key: text(),
                attempts: 4,
            },
            CoordError::Other(anyhow::anyhow!("other")),
        ];
        errors.extend(store_errors().into_iter().map(CoordError::Store));
        errors
    }
    fn git_errors() -> Vec<GitError> {
        let (name, expected, actual) = conflict();
        vec![
            GitError::Io(io()),
            GitError::Gix("object".into()),
            GitError::Pack,
            GitError::RefConflict {
                name,
                expected,
                actual,
            },
            GitError::MissingObject { oid: text() },
            GitError::Fsck(text()),
            GitError::Subprocess {
                cmd: text(),
                status: Some(128),
                stderr: "fatal".to_owned(),
            },
            GitError::InvalidInput(text()),
            GitError::Protocol(text()),
            GitError::AbsentPack { checksum: text() },
            GitError::TimeLimit,
            GitError::RefusedConfiguration {
                path: "config".into(),
            },
        ]
    }

    #[test]
    fn a_copy_keeps_the_variant_and_the_text() {
        let (name, expected, actual) = conflict();
        let mut errors = vec![
            WalError::NotFound,
            WalError::AlreadyExists,
            WalError::Replaced,
            WalError::StorageMismatch,
            WalError::RefConflict {
                name,
                expected,
                actual,
            },
            WalError::Corrupt(text()),
            WalError::Invalid(text()),
            WalError::Retry { attempts: 3 },
            WalError::CommitUnknown(text()),
            WalError::AbsentConflict,
            WalError::StateChanged,
            WalError::TooManyMarks,
            WalError::Io(io()),
            WalError::TooLarge { bytes: 9, max: 5 },
        ];
        errors.extend(store_errors().into_iter().map(WalError::Store));
        errors.extend(coord_errors().into_iter().map(WalError::Coord));
        errors.extend(git_errors().into_iter().map(WalError::Git));
        for error in errors {
            let copy = copy_error(&error);
            assert_eq!(copy.to_string(), error.to_string());
            assert_eq!(discriminant(&copy), discriminant(&error), "{error:?}");
            match (&copy, &error) {
                (WalError::Store(a), WalError::Store(b))
                | (WalError::Coord(CoordError::Store(a)), WalError::Coord(CoordError::Store(b))) => {
                    assert_eq!(discriminant(a), discriminant(b), "{error:?}");
                }
                (WalError::Coord(a), WalError::Coord(b)) => {
                    assert_eq!(discriminant(a), discriminant(b), "{error:?}");
                }
                (WalError::Git(GitError::Io(a)), WalError::Git(GitError::Io(b)))
                | (WalError::Io(a), WalError::Io(b)) => assert_eq!(a.kind(), b.kind()),
                (WalError::Git(a), WalError::Git(b)) => {
                    assert_eq!(discriminant(a), discriminant(b), "{error:?}");
                }
                _ => {}
            }
        }
    }
}
