// Test fixtures use panics to fail the test, including shared helper functions.
#![allow(clippy::unwrap_used)]

mod common;

use common::{History, oid, run_git};
use walgit_git::stop::StopSignal;
use walgit_git::stored_contents::{
    all_in_history, commits_of, objects_of_tips, root_commits, stored_blobs,
};
use walgit_git::{AbsentSet, GitError};

fn loose(h: &History, id: &str) -> std::path::PathBuf {
    let (fan, rest) = id.split_at(2);
    h.src.dir.join(".git/objects").join(fan).join(rest)
}

#[test]
fn the_list_has_each_blob_and_only_blobs() {
    for format in ["sha1", "sha256"] {
        let h = History::new(format);
        let git_dir = h.src.dir.join(".git");
        let never = StopSignal::never();
        let loose = stored_blobs(&git_dir, None, &never).unwrap();
        run_git(&h.src.dir, &["repack", "-q", "-a", "-d"]);
        let packed = stored_blobs(&git_dir, None, &never).unwrap();
        let ids = |blobs: &[walgit_git::stored_contents::StoredBlob]| {
            blobs.iter().map(|b| (b.id, b.size)).collect::<Vec<_>>()
        };
        assert_eq!(ids(&loose), ids(&packed), "{format}");
        for id in [&h.a1, &h.a2, &h.a3, &h.b3, &h.old1, &h.x1] {
            let blob = packed.iter().find(|b| b.id == oid(id)).unwrap();
            assert!(blob.size > 0 && blob.stored_size > 0, "{format}");
        }
        assert!(packed.iter().all(|b| b.id != oid(&h.c1)), "{format}");
        assert!(packed.windows(2).all(|two| two[0].id < two[1].id));
    }
}

#[test]
fn an_absent_object_must_be_in_the_record() {
    for format in ["sha1", "sha256"] {
        let h = History::new(format);
        let git_dir = h.src.dir.join(".git");
        let never = StopSignal::never();
        let none = AbsentSet::default();
        let walk = |tip: &str, absent: &AbsentSet| {
            objects_of_tips(&git_dir, &[oid(tip)], &[], absent, &never)
        };
        let all = walk(&h.c3, &none).unwrap();
        assert!(all.contains(&oid(&h.a2)) && all.contains(&oid(&h.c1)));
        assert!(!walk(&h.c1, &none).unwrap().contains(&oid(&h.a2)));
        // A ref can lead to a blob.
        let blob = walk(&h.a2, &none).unwrap();
        assert_eq!(blob.as_slice(), [oid(&h.a2)], "{format}");
        assert!(
            objects_of_tips(&git_dir, &[], &[], &none, &never)
                .unwrap()
                .is_empty()
        );

        std::fs::remove_file(loose(&h, &h.a2)).unwrap();
        let error = walk(&h.c3, &none).unwrap_err();
        assert!(matches!(&error, GitError::MissingObject { oid } if *oid == h.a2));
        let absent = AbsentSet::from_unsorted(vec![oid(&h.a2)]);
        assert_eq!(walk(&h.c3, &absent).unwrap().as_slice(), all.as_slice());
        // The record names no commit, so an absent one stays an error.
        std::fs::remove_file(loose(&h, &h.c2)).unwrap();
        assert!(walk(&h.c3, &absent).is_err(), "{format}");
    }
}

#[test]
fn a_damaged_object_gives_an_error() {
    use std::os::unix::fs::PermissionsExt;
    let h = History::new("sha1");
    let git_dir = h.src.dir.join(".git");
    let path = loose(&h, &h.a2);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::fs::write(&path, "damaged").unwrap();
    assert!(stored_blobs(&git_dir, None, &StopSignal::never()).is_err());
}

#[test]
fn commits_and_their_history() {
    for format in ["sha1", "sha256"] {
        let h = History::new(format);
        let git_dir = h.src.dir.join(".git");
        let never = StopSignal::never();
        let absent = "1".repeat(h.c1.len());
        let tag = h.src.annotated_tag("v1", &h.c2);
        let ids = [&tag, &h.a2, &absent, &h.c3].map(|id| oid(id));
        let commits = commits_of(&git_dir, &ids, &never).unwrap();
        assert_eq!(commits, [Some(oid(&h.c2)), None, None, Some(oid(&h.c3))]);

        let inside = |commits: &[&String], tip: &str| {
            let commits: Vec<_> = commits.iter().map(|id| oid(id)).collect();
            all_in_history(&git_dir, &commits, &oid(tip), &never)
        };
        assert!(inside(&[&h.c1, &h.c3], &h.c3).unwrap(), "{format}");
        assert!(!inside(&[&h.c1, &h.c3], &h.c2).unwrap(), "{format}");
        assert!(inside(&[&absent], &h.c2).is_err(), "{format}");
        let roots = root_commits(&git_dir, &oid(&h.c3), &never).unwrap();
        assert!(roots.len() == 1 && inside(&[&roots[0].to_string()], &h.c1).unwrap());

        let ids = AbsentSet::from_unsorted(vec![oid(&h.a2)]);
        let some = stored_blobs(&git_dir, Some(&ids), &never).unwrap();
        assert_eq!(some.iter().map(|b| b.id).collect::<Vec<_>>(), [oid(&h.a2)]);
        let ids = AbsentSet::from_unsorted(vec![oid(&absent)]);
        assert!(stored_blobs(&git_dir, Some(&ids), &never).is_err());
    }
}
