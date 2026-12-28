//! The test of contents by their size and their text.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::Path;

use gix_hash::ObjectId;

use crate::GitError;
use crate::content_rule::{ContentRule, git_records, with_git};
use crate::stop::StopSignal;

const BUFFER_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum RefusalReason {
    TooLarge,
    /// A NUL byte or invalid UTF-8.
    Binary,
}

impl RefusalReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TooLarge => "too_large",
            Self::Binary => "binary",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub reason: RefusalReason,
    /// The size of the full content.
    pub size: u64,
}

pub type Refusals = BTreeMap<ObjectId, Refusal>;

/// The blobs of `ids` that `rule` refuses. The repository or its alternates must have
/// each one. The size comes first, so a content above the limit is never read.
/// Blocks: call it on a blocking thread.
pub fn refused_contents(
    git_dir: &Path,
    ids: &[ObjectId],
    rule: &ContentRule,
    stop: &StopSignal,
) -> Result<Refusals, GitError> {
    let mut refused = Refusals::new();
    if ids.is_empty() || !rule.tests_contents() {
        return Ok(refused);
    }
    let mut texts = Vec::new();
    let mut expected = ids.iter();
    let args = ["cat-file", "--batch-check", "--buffer"];
    git_records(git_dir, &args, &lines(ids), b'\n', stop, |record| {
        let id = expected
            .next()
            .ok_or_else(|| GitError::Fsck("more answers than objects".into()))?;
        let size = blob_size(record, id)?;
        if rule.too_large(size) {
            let reason = RefusalReason::TooLarge;
            refused.insert(*id, Refusal { reason, size });
        } else {
            texts.push((*id, size));
        }
        Ok(())
    })?;
    if let Some(id) = expected.next() {
        return Err(GitError::Fsck(format!("no answer for object {id}")));
    }
    if !rule.text_only() || texts.is_empty() {
        return Ok(refused);
    }

    let ids: Vec<ObjectId> = texts.iter().map(|(id, _)| *id).collect();
    let args = ["cat-file", "--batch", "--buffer"];
    with_git(git_dir, &args, &lines(&ids), stop, |output| {
        let mut output = BufReader::with_capacity(BUFFER_BYTES, output);
        let mut header = Vec::new();
        for (id, size) in &texts {
            stop.check()?;
            header.clear();
            output.read_until(b'\n', &mut header)?;
            let Some(record) = header.strip_suffix(b"\n") else {
                return Ok(false);
            };
            if blob_size(record, id)? != *size {
                return Err(GitError::Fsck(format!("two sizes for object {id}")));
            }
            let Some(text) = read_text(&mut output, *size, stop)? else {
                return Ok(false);
            };
            if !text {
                let reason = RefusalReason::Binary;
                refused.insert(
                    *id,
                    Refusal {
                        reason,
                        size: *size,
                    },
                );
            }
        }
        Ok(output.fill_buf()?.is_empty())
    })?;
    Ok(refused)
}

fn lines(ids: &[ObjectId]) -> Vec<u8> {
    let lines: Vec<String> = ids.iter().map(|id| format!("{id}\n")).collect();
    lines.concat().into_bytes()
}

/// Reads `<id> blob <size>`.
fn blob_size(record: &[u8], id: &ObjectId) -> Result<u64, GitError> {
    let size = std::str::from_utf8(record)
        .ok()
        .and_then(|text| text.strip_prefix(&format!("{id} blob ")))
        .and_then(|size| size.parse().ok());
    size.ok_or_else(|| GitError::Fsck(format!("object {id} is not a present blob")))
}

/// Reads one content and the line feed after it. None is an early end.
fn read_text(
    output: &mut impl BufRead,
    size: u64,
    stop: &StopSignal,
) -> Result<Option<bool>, GitError> {
    let mut test = TextTest::default();
    let mut rest = size;
    while rest > 0 {
        stop.check()?;
        let buffer = output.fill_buf()?;
        if buffer.is_empty() {
            return Ok(None);
        }
        let len = usize::try_from(rest).map_or(buffer.len(), |rest| rest.min(buffer.len()));
        let (part, _) = buffer.split_at(len);
        test.push(part);
        output.consume(len);
        rest -= len as u64;
    }
    let mut end = [0];
    if output.read(&mut end)? == 0 {
        return Ok(None);
    }
    if end != *b"\n" {
        return Err(GitError::Protocol(
            "unexpected output of git cat-file".into(),
        ));
    }
    Ok(Some(test.finish()))
}

/// Finds a NUL byte and invalid UTF-8 in a content that comes in parts.
#[derive(Default)]
struct TextTest {
    failed: bool,
    /// The start of a character whose end is in the next part: at most 3 bytes.
    carry: Vec<u8>,
}

impl TextTest {
    fn push(&mut self, mut part: &[u8]) {
        if self.failed {
            return;
        }
        if part.contains(&0) {
            self.failed = true;
            return;
        }
        while !self.carry.is_empty() {
            let Some((first, rest)) = part.split_first() else {
                return;
            };
            self.carry.push(*first);
            part = rest;
            match std::str::from_utf8(&self.carry) {
                Ok(_) => self.carry.clear(),
                Err(e) if e.error_len().is_none() => {}
                Err(_) => {
                    self.failed = true;
                    return;
                }
            }
        }
        if let Err(e) = std::str::from_utf8(part) {
            if e.error_len().is_some() {
                self.failed = true;
            } else {
                let (_, start) = part.split_at(e.valid_up_to());
                self.carry.extend_from_slice(start);
            }
        }
    }

    fn finish(&self) -> bool {
        !self.failed && self.carry.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn is_text(content: &[u8], part: usize) -> bool {
        let mut test = TextTest::default();
        for part in content.chunks(part) {
            test.push(part);
        }
        test.finish()
    }

    #[test]
    fn the_border_of_a_part_does_not_change_the_result() {
        let texts = ["", "a", "aé", "a€b", "😀", "é€😀é"];
        let others: [&[u8]; 8] = [
            b"a\0",
            b"\xff",
            b"a\xc3",
            b"\xe2\x82",
            b"\xf0\x9f\x98",
            b"\xc3a",
            b"\xed\xa0\x80",
            b"\xff\xfea\0b\0",
        ];
        for part in 1..=8 {
            for text in texts {
                assert!(is_text(text.as_bytes(), part), "{text:?} by {part}");
            }
            for other in others {
                assert!(!is_text(other, part), "{other:?} by {part}");
            }
        }
    }

    #[test]
    fn an_early_end_is_not_a_text() {
        let stop = StopSignal::never();
        let read = |output: &[u8], size| read_text(&mut &*output, size, &stop);
        assert_eq!(read(b"abc\n", 3).unwrap(), Some(true));
        assert_eq!(read(b"abc", 3).unwrap(), None);
        assert_eq!(read(b"ab", 3).unwrap(), None);
        assert!(read(b"abcd\n", 3).is_err());
    }
}
