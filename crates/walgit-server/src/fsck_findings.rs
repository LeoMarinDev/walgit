//! The verdict over the lines of `git fsck`, which knows nothing about permitted
//! absent blobs (D50). No I/O: the audit op gives the lines, the sets and the log.

use std::collections::HashMap;
use std::sync::Arc;

use gix_hash::ObjectId;
use walgit_git::{AbsentSet, FsckReport};

use crate::ops::Log;

/// Bits of the exit code of `git fsck`.
const EXIT_BAD_OBJECT: i32 = 1;
const EXIT_ABSENT_OBJECT: i32 = 2;

/// Shortest object ID in hex (SHA-1).
const MIN_ID_LEN: usize = 40;

/// Problems that `git fsck` reports for one absent blob.
#[derive(Default)]
struct BlobProblems {
    missing: u64,
    links: u64,
    unread: u64,
}

pub(crate) struct Findings {
    /// The record at the start of the run: its blobs stay out of the log.
    hide: Arc<AbsentSet>,
    blobs: HashMap<ObjectId, BlobProblems>,
    /// Absent trees, commits and tags. Nothing excuses them.
    other_missing: Vec<String>,
    /// A `broken link from` line without its `to` line.
    link: Option<String>,
}

pub(crate) struct Verdict {
    pub ok: bool,
    pub problems: u64,
    /// Absent objects that are not permitted, sorted and unique.
    pub missing: Vec<String>,
    /// Number of excused blobs.
    pub permitted: u64,
    /// Findings that `push` did not log.
    pub revealed: Vec<ObjectId>,
}

enum Line {
    MissingBlob(ObjectId),
    MissingOther(String),
    LinkFrom,
    /// The target of a broken link; `None` if it is not a blob.
    LinkTo(Option<ObjectId>),
    /// An absent `.gitmodules` or `.gitattributes` blob.
    Unread(ObjectId),
    Other,
}

fn parse(line: &str) -> Line {
    let id = |text: &str| ObjectId::from_hex(text.as_bytes()).ok();
    let words: Vec<&str> = line.split_ascii_whitespace().take(5).collect();
    match words.as_slice() {
        ["missing", kind, name, ..] if line.starts_with("missing ") => match (*kind, id(name)) {
            ("blob", Some(blob)) => Line::MissingBlob(blob),
            _ if name.len() >= MIN_ID_LEN => Line::MissingOther((*name).to_owned()),
            _ => Line::Other,
        },
        ["broken", "link", "from", ..] => Line::LinkFrom,
        ["to", "blob", name] if line.starts_with(' ') => {
            id(name).map_or(Line::Other, |blob| Line::LinkTo(Some(blob)))
        }
        ["to", _, _] if line.starts_with(' ') => Line::LinkTo(None),
        [
            "error",
            "in",
            "blob",
            name,
            "gitmodulesMissing:" | "gitattributesMissing:",
        ] => name
            .strip_suffix(':')
            .and_then(id)
            .map_or(Line::Other, Line::Unread),
        _ => Line::Other,
    }
}

impl Findings {
    pub fn new(hide: Arc<AbsentSet>) -> Self {
        Self {
            hide,
            blobs: HashMap::new(),
            other_missing: Vec::new(),
            link: None,
        }
    }

    /// Takes one line of `git fsck`. Each line that is not hidden goes to `log`.
    pub fn push(&mut self, line: String, log: Log<'_>) {
        let blob = match parse(&line) {
            Line::MissingBlob(id) => {
                self.blobs.entry(id).or_default().missing += 1;
                Some(id)
            }
            Line::Unread(id) => {
                self.blobs.entry(id).or_default().unread += 1;
                Some(id)
            }
            Line::LinkFrom => {
                self.log_link(log);
                if self.hide.is_empty() {
                    log(line.clone());
                }
                self.link = Some(line);
                return;
            }
            Line::LinkTo(target) if self.link.is_some() => {
                if let Some(id) = target {
                    self.blobs.entry(id).or_default().links += 1;
                }
                if target.is_some_and(|id| self.hide.contains(&id)) {
                    self.link = None;
                } else {
                    self.log_link(log);
                }
                target
            }
            Line::MissingOther(id) => {
                self.other_missing.push(id);
                None
            }
            // Can come between the two lines of a link, so `link` stays.
            Line::LinkTo(_) | Line::Other => None,
        };
        if !blob.is_some_and(|id| self.hide.contains(&id)) {
            log(line);
        }
    }

    /// Logs the first line of a link, unless `push` did so immediately.
    fn log_link(&mut self, log: Log<'_>) {
        if let Some(link) = self.link.take()
            && !self.hide.is_empty()
        {
            log(link);
        }
    }

    /// Excuses each blob of `permitted` that `required` does not name. `lost` is
    /// the part of `required` that the store does not have: `git fsck` reports
    /// such a blob only if a ref reaches it.
    pub fn finish(
        mut self,
        report: &FsckReport,
        permitted: &AbsentSet,
        required: &AbsentSet,
        lost: &AbsentSet,
        log: Log<'_>,
    ) -> Verdict {
        self.log_link(log);
        let mut verdict = Verdict {
            ok: false,
            problems: report.problems,
            missing: self.other_missing,
            permitted: 0,
            revealed: Vec::new(),
        };
        let mut excused_bits = 0;
        for (id, found) in &self.blobs {
            if permitted.contains(id) && !required.contains(id) {
                let lines = found.missing + found.links + found.unread;
                verdict.problems = verdict.problems.saturating_sub(lines);
                verdict.permitted += 1;
                if found.missing + found.links > 0 {
                    excused_bits |= EXIT_ABSENT_OBJECT;
                }
                if found.unread > 0 {
                    excused_bits |= EXIT_BAD_OBJECT;
                }
                continue;
            }
            if found.missing > 0 {
                verdict.missing.push(id.to_string());
            }
            if self.hide.contains(id) {
                verdict.revealed.push(*id);
            }
        }
        for id in lost.as_slice() {
            if self.blobs.get(id).is_none_or(|found| found.missing == 0) {
                verdict.problems += 1;
                verdict.missing.push(id.to_string());
                verdict.revealed.push(*id);
            }
        }
        verdict.missing.sort_unstable();
        verdict.missing.dedup();
        verdict.revealed.sort_unstable();
        verdict.revealed.dedup();
        // Each bit needs its own excused line; a signal has no code.
        let code_excused = report.exit_code.is_some_and(|c| c & !excused_bits == 0);
        // The stored report has no exit code, so its count must show this failure.
        if verdict.problems == 0 && !code_excused {
            verdict.problems = 1;
            log(match report.exit_code {
                Some(code) => format!("the lines of git fsck do not explain its exit code {code}"),
                None => "a signal stopped git fsck".to_owned(),
            });
        }
        verdict.ok = verdict.problems == 0;
        verdict
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    const X: &str = "1111111111111111111111111111111111111111";
    const Y: &str = "2222222222222222222222222222222222222222";
    const Z: &str = "3333333333333333333333333333333333333333";
    const TREE: &str = "4444444444444444444444444444444444444444";
    const NONE: &[&str] = &[];

    fn set(ids: &[&str]) -> AbsentSet {
        let parse = |id: &&str| ObjectId::from_hex(id.as_bytes()).unwrap();
        AbsentSet::from_unsorted(ids.iter().map(parse).collect())
    }

    fn link(blob: &str) -> [String; 2] {
        [
            format!("broken link from    tree {TREE}"),
            format!("              to    blob {blob}"),
        ]
    }

    /// What `git fsck` prints for one absent blob of one tree.
    fn three(blob: &str) -> Vec<String> {
        let mut lines = link(blob).to_vec();
        lines.push(format!("missing blob {blob}"));
        lines
    }

    struct Case<'a> {
        lines: Vec<String>,
        hide: &'a [&'a str],
        permitted: &'a [&'a str],
        required: &'a [&'a str],
        lost: &'a [&'a str],
        exit_code: Option<i32>,
        problems: u64,
    }

    impl Case<'_> {
        fn run(&self) -> (Verdict, Vec<String>) {
            let logged = Mutex::new(Vec::new());
            let log = |line: String| logged.lock().unwrap().push(line);
            let mut findings = Findings::new(Arc::new(set(self.hide)));
            for line in &self.lines {
                findings.push(line.clone(), &log);
            }
            let report = FsckReport {
                ok: self.exit_code == Some(0) && self.problems == 0,
                exit_code: self.exit_code,
                problems: self.problems,
            };
            let verdict = findings.finish(
                &report,
                &set(self.permitted),
                &set(self.required),
                &set(self.lost),
                &log,
            );
            (verdict, logged.into_inner().unwrap())
        }
    }

    /// One blob that the record permits from the start to the end of the run.
    fn permitted(lines: Vec<String>, exit_code: Option<i32>, problems: u64) -> Case<'static> {
        Case {
            lines,
            hide: &[X],
            permitted: &[X],
            required: NONE,
            lost: NONE,
            exit_code,
            problems,
        }
    }

    fn unread(blob: &str) -> String {
        format!("error in blob {blob}: gitmodulesMissing: unable to read .gitmodules blob")
    }

    fn revealed(verdict: &Verdict) -> Vec<String> {
        verdict.revealed.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn without_a_record_the_report_stays_as_it_is() {
        let case = Case {
            hide: NONE,
            permitted: NONE,
            ..permitted(three(X), Some(2), 2)
        };
        let (verdict, logged) = case.run();
        assert!(!verdict.ok);
        assert_eq!(verdict.problems, 2);
        assert_eq!(verdict.missing, [X]);
        assert_eq!(verdict.permitted, 0);
        assert!(verdict.revealed.is_empty());
        assert_eq!(logged, three(X), "each line one time, in its sequence");

        // Only a `missing` line puts an object on the list.
        let (verdict, logged) = Case {
            lines: vec![unread(X)],
            exit_code: Some(1),
            problems: 1,
            ..case
        }
        .run();
        assert!(!verdict.ok && verdict.missing.is_empty());
        assert_eq!(verdict.problems, 1);
        assert_eq!(logged, [unread(X)]);

        let (verdict, logged) = Case {
            lines: Vec::new(),
            exit_code: Some(0),
            problems: 0,
            ..case
        }
        .run();
        assert!(verdict.ok && verdict.missing.is_empty() && logged.is_empty());
    }

    #[test]
    fn a_permitted_blob_is_no_finding() {
        let mut two_parents = link(X).to_vec();
        two_parents.extend(three(X));
        let mut also_unread = three(X);
        also_unread.push(unread(X));
        for case in [
            permitted(three(X), Some(2), 2),
            permitted(two_parents, Some(2), 3),
            permitted(also_unread, Some(3), 3),
        ] {
            let (verdict, logged) = case.run();
            assert!(verdict.ok, "{:?}", case.lines);
            assert_eq!(verdict.problems, 0, "{:?}", case.lines);
            assert_eq!(verdict.permitted, 1);
            assert!(verdict.missing.is_empty() && verdict.revealed.is_empty());
            assert!(logged.is_empty(), "{logged:?}");
        }
    }

    #[test]
    fn a_line_between_the_two_lines_of_a_link_is_kept() {
        let noise = "warning: unrelated".to_owned();
        let mut lines = three(X);
        lines.insert(1, noise.clone());
        let (verdict, logged) = permitted(lines, Some(2), 2).run();
        assert!(verdict.ok);
        assert_eq!(logged, [noise]);
    }

    #[test]
    fn a_required_blob_is_a_finding_even_if_the_record_names_it() {
        let case = Case {
            required: &[X],
            lost: &[X],
            ..permitted(three(X), Some(2), 2)
        };
        let (verdict, _) = case.run();
        assert!(!verdict.ok);
        assert_eq!((verdict.problems, verdict.permitted), (2, 0));
        assert_eq!(verdict.missing, [X]);
        assert_eq!(revealed(&verdict), [X]);

        // No ref reaches the blob, so `git fsck` is clean.
        let (verdict, _) = Case {
            lines: Vec::new(),
            exit_code: Some(0),
            problems: 0,
            ..case
        }
        .run();
        assert!(!verdict.ok);
        assert_eq!(verdict.problems, 1);
        assert_eq!(verdict.missing, [X]);
        assert_eq!(revealed(&verdict), [X]);

        let (verdict, _) = Case {
            hide: &[X, Z],
            permitted: &[X, Z],
            required: &[X],
            lost: &[X],
            ..permitted(three(Z), Some(2), 2)
        }
        .run();
        assert!(!verdict.ok);
        assert_eq!((verdict.problems, verdict.permitted), (1, 1));
        assert_eq!(verdict.missing, [X]);
    }

    /// `git fsck` prints only this line for the `.gitmodules` blob of a commit that
    /// no ref reaches. The repair needs the blob in `missing`.
    #[test]
    fn a_required_blob_without_a_missing_line_is_a_finding() {
        let (verdict, logged) = Case {
            required: &[X],
            lost: &[X],
            ..permitted(vec![unread(X)], Some(1), 1)
        }
        .run();
        assert!(!verdict.ok);
        assert_eq!((verdict.problems, verdict.permitted), (2, 0));
        assert_eq!(verdict.missing, [X]);
        assert_eq!(revealed(&verdict), [X]);
        assert!(logged.is_empty(), "`revealed` reports it: {logged:?}");
    }

    #[test]
    fn the_record_at_the_end_of_the_run_decides() {
        let (verdict, logged) = Case {
            hide: NONE,
            ..permitted(three(X), Some(2), 2)
        }
        .run();
        assert!(verdict.ok, "the record got the blob during the run");
        assert_eq!(verdict.problems, 0);
        assert!(verdict.revealed.is_empty());
        assert_eq!(logged, three(X));

        let (verdict, _) = Case {
            permitted: NONE,
            ..permitted(three(X), Some(2), 2)
        }
        .run();
        assert!(!verdict.ok, "the record lost the blob during the run");
        assert_eq!(verdict.problems, 2);
        assert_eq!(verdict.missing, [X]);
        assert_eq!(revealed(&verdict), [X]);
    }

    #[test]
    fn only_a_blob_can_be_permitted() {
        let line = format!("missing tree {Y}");
        let (verdict, logged) = Case {
            hide: &[Y],
            permitted: &[Y],
            ..permitted(vec![line.clone()], Some(2), 1)
        }
        .run();
        assert!(!verdict.ok);
        assert_eq!(verdict.problems, 1);
        assert_eq!(verdict.missing, [Y]);
        assert_eq!(logged, [line]);
    }

    /// The stored report has only the count, so the count shows the failure.
    #[test]
    fn an_exit_code_without_an_excused_line_is_a_failure() {
        for code in [Some(3), Some(4), Some(6), Some(128), None] {
            let (verdict, logged) = permitted(three(X), code, 2).run();
            assert_eq!(verdict.problems, 1, "{code:?}");
            assert!(!verdict.ok, "{code:?}");
            let cause = match code {
                Some(code) => format!("the lines of git fsck do not explain its exit code {code}"),
                None => "a signal stopped git fsck".to_owned(),
            };
            assert_eq!(logged, [cause]);
        }
    }

    #[test]
    fn a_link_without_its_target_reaches_the_log() {
        let [from, _] = link(X);
        let (_, logged) = permitted(vec![from.clone()], None, 1).run();
        assert_eq!(logged, [from]);
    }
}
