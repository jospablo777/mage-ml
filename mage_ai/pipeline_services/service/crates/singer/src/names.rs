//! Column names as the Python SQL destinations write them (`clean_column_name`): lower
//! case when asked, each character Python's `re` does not match with `\w` replaced by `_`,
//! and a reserved word (`SQL_RESERVED_WORDS_SUBSET`) prefixed with `_` unless reserved words
//! are allowed.

mod python_word;

pub(crate) use python_word::MYSQL_RESERVED;
use python_word::{NOT_PRINTABLE, RESERVED, WORD};

/// Whether Python's `re` matches `c` with `\w` (Unicode word characters of the Python
/// version the table was generated with).
pub fn is_python_word(c: char) -> bool {
    let code = c as u32;
    WORD.binary_search_by(|&(start, end)| {
        if code < start {
            std::cmp::Ordering::Greater
        } else if code > end {
            std::cmp::Ordering::Less
        } else {
            std::cmp::Ordering::Equal
        }
    })
    .is_ok()
}

/// Whether Python's `str.isprintable()` is true for `c`: `repr()` writes it as it is.
pub fn is_python_printable(c: char) -> bool {
    let code = c as u32;
    NOT_PRINTABLE
        .binary_search_by(|&(start, end)| {
            if code < start {
                std::cmp::Ordering::Greater
            } else if code > end {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_err()
}

pub fn clean_column_name(name: &str, lower_case: bool, allow_reserved_words: bool) -> String {
    let lowered;
    let name = if lower_case {
        lowered = name.to_lowercase();
        lowered.as_str()
    } else {
        name
    };
    let cleaned: String = name
        .chars()
        .map(|c| if is_python_word(c) { c } else { '_' })
        .collect();
    if !allow_reserved_words && RESERVED.contains(&cleaned.to_uppercase().as_str()) {
        format!("_{cleaned}")
    } else {
        cleaned
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_cleaned_as_python_cleans_them() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../tests/golden/names.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let name = case["name"].as_str().unwrap();
            let lower = case["lower"].as_bool().unwrap();
            let reserved = case["reserved"].as_bool().unwrap();
            assert_eq!(
                clean_column_name(name, lower, reserved),
                case["clean"].as_str().unwrap(),
                "{name:?} lower={lower} reserved={reserved}"
            );
        }
    }

    #[test]
    fn the_word_table_is_sorted_and_disjoint() {
        for pair in WORD.windows(2) {
            assert!(pair[0].1 < pair[1].0, "{pair:?}");
        }
        assert!(is_python_word('a') && is_python_word('_') && is_python_word('9'));
        assert!(!is_python_word('-') && !is_python_word(' ') && !is_python_word('$'));
    }
}
