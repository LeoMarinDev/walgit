//! The limit in bytes for a text that a record keeps.

/// Replaces the middle of a text that is too long.
const CUT: &str = " [...] ";

/// The start of an error names the command, and Git writes the cause last, so keep both. The
/// result has at most `limit` bytes.
pub(crate) fn shorten(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_string();
    }
    let half = limit.saturating_sub(CUT.len()) / 2;
    let (start, _) = text.split_at(text.floor_char_boundary(half));
    let (_, last) = text.split_at(text.ceil_char_boundary(text.len() - half));
    format!("{start}{CUT}{last}")
}

#[cfg(test)]
mod tests {
    use super::{CUT, shorten};

    const LIMIT: usize = 1024;

    #[test]
    fn a_text_up_to_the_limit_stays_the_same() {
        for length in [0, LIMIT - 1, LIMIT] {
            let text = "e".repeat(length);
            assert_eq!(shorten(&text, LIMIT), text, "{length} bytes");
        }
    }

    /// Each offset puts a cut at a different byte of a character.
    #[test]
    fn a_cut_keeps_the_start_and_the_end_at_character_boundaries() {
        for start in ["", "a", "ab", "abc"] {
            let text = format!("{start}{}last", "\u{1F600}".repeat(1000));
            let short = shorten(&text, LIMIT);
            let length = short.len();
            assert!((LIMIT - 7..=LIMIT).contains(&length), "{length} bytes");
            assert!(short.starts_with(&format!("{start}\u{1F600}")), "{short}");
            assert!(short.ends_with("\u{1F600}last"), "{short}");
            assert!(short.contains(CUT), "{short}");
        }
    }
}
