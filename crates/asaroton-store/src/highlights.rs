//! What a client is to highlight in the results of a search.

use std::collections::{BTreeSet, HashSet};

use crate::{SearchMode, types::SEARCH_STOP_WORDS, types::substring_terms};

#[cfg(feature = "mysql")]
fn stem(word: &str) -> String {
    frostem::Stemmer::new(frostem::Algorithm::English)
        .stem(word)
        .into_owned()
}

/// Without the stemmer only the words themselves are known.
#[cfg(not(feature = "mysql"))]
fn stem(word: &str) -> String {
    word.to_owned()
}

fn words(text: &str) -> impl Iterator<Item = String> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_lowercase)
}

/// The words that a search for `term` looks for: not those that a result must not have (`-word`,
/// `-"a phrase"`), nor those that every text has.
fn words_of_term(term: &str) -> impl Iterator<Item = String> {
    let mut wanted = Vec::new();
    let mut negative = false;
    // Every second part is a quoted phrase.
    for (n, part) in term.split('"').enumerate() {
        if n % 2 == 1 {
            if !negative {
                wanted.extend(words(part));
            }
            continue;
        }
        negative = part.ends_with('-');
        for word in part.split_whitespace() {
            if !word.starts_with('-') && !word.eq_ignore_ascii_case("or") {
                wanted.extend(words(word));
            }
        }
    }
    let stops: HashSet<&str> = SEARCH_STOP_WORDS.split_ascii_whitespace().collect();
    wanted
        .into_iter()
        .filter(move |word| !stops.contains(word.as_str()))
}

/// What a search for `term` found in `texts`, in lower case: the terms of a substring search, and
/// each form of a word that is there, as a search for "run" finds "running" too.
pub fn search_highlights<'a>(
    term: &str,
    mode: SearchMode,
    min_length: usize,
    texts: impl Iterator<Item = &'a str>,
) -> Vec<String> {
    let mut out = BTreeSet::new();
    if mode != SearchMode::Word {
        out.extend(
            substring_terms(term, min_length)
                .iter()
                .map(|t| t.to_lowercase()),
        );
    }
    if mode != SearchMode::Substring {
        let wanted: HashSet<String> = words_of_term(term).map(|word| stem(&word)).collect();
        if !wanted.is_empty() {
            out.extend(
                texts
                    .flat_map(words)
                    .filter(|word| wanted.contains(&stem(word))),
            );
        }
    }
    out.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::search_highlights;
    use crate::SearchMode;

    #[test]
    fn the_words_that_were_found_are_highlighted() {
        let texts = [
            "The foxes were Running",
            "one fox, two cats",
            "a fox-hole or so",
        ];
        let of = |term, mode| search_highlights(term, mode, 3, texts.into_iter());
        assert_eq!(of("one OR two", SearchMode::Word), ["one", "two"]);
        assert_eq!(of("two -one -\"fox hole\"", SearchMode::Word), ["two"]);
        assert_eq!(of("\"two cats\"", SearchMode::Word), ["cats", "two"]);
        assert_eq!(of("nothing the", SearchMode::Word), [""; 0]);
        assert_eq!(of("Ox-H", SearchMode::Substring), ["ox-h"]);
        assert_eq!(of("one", SearchMode::Both), ["one"]);
        assert_eq!(of("", SearchMode::Both), [""; 0]);
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn every_form_of_a_word_is_highlighted() {
        let texts = ["The foxes were Running", "one fox, two cats"];
        let found = search_highlights("fox run", SearchMode::Word, 3, texts.into_iter());
        assert_eq!(found, ["fox", "foxes", "running"]);
    }
}
