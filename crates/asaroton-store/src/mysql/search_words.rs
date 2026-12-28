//! Word indexing and parsing for the positional search index.

use frostem::{Algorithm, Stemmer};
use serde::Serialize;
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

use crate::types::SEARCH_STOP_WORDS;

fn normalized(text: &str) -> String {
    text.nfd()
        .filter(|&c| !is_combining_mark(c))
        .flat_map(char::to_lowercase)
        .collect()
}

fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
}

pub(super) fn tokens(text: &str) -> Vec<String> {
    let stemmer = Stemmer::new(Algorithm::English);
    words(&normalized(text))
        .map(|w| stemmer.stem(w).into_owned())
        .collect()
}

#[derive(Default, Serialize)]
pub(super) struct Group {
    required: usize,
    clauses: Vec<Clause>,
}

#[derive(Serialize)]
struct Clause {
    negative: bool,
    length: usize,
    terms: Vec<String>,
}

impl Group {
    fn add(&mut self, negative: bool, terms: Vec<String>) {
        self.required += usize::from(!negative);
        self.clauses.push(Clause {
            negative,
            length: terms.len(),
            terms,
        });
    }

    pub(super) fn negative_only(&self) -> bool {
        self.required == 0
    }
}

/// One word of each group, the longest one, of which every match has at least one. None if there is
/// a group that only names what a match does not have.
pub(super) fn needed(groups: &[Group]) -> Option<Vec<&str>> {
    groups
        .iter()
        .map(|group| {
            let wanted = group.clauses.iter().filter(|clause| !clause.negative);
            let words = wanted.flat_map(|clause| &clause.terms);
            words.map(String::as_str).max_by_key(|word| word.len())
        })
        .collect()
}

/// Matrix search accepts a whitespace conjunction, OR, -"excluded phrases", and
/// ordinary quoted phrases. Treat punctuation and SQL/FTS operators as data.
pub(super) fn parse(text: &str) -> Vec<Group> {
    let stemmer = Stemmer::new(Algorithm::English);
    let mut groups = Vec::new();
    let mut group = Group::default();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        let negative = c == '-';
        let Some(first) = (if negative { chars.next() } else { Some(c) }) else {
            break;
        };
        let phrase = first == '"';
        let mut raw = String::new();
        if phrase {
            raw.extend(chars.by_ref().take_while(|c| *c != '"'));
        } else {
            raw.push(first);
            while chars
                .peek()
                .is_some_and(|c| !c.is_whitespace() && *c != '"')
            {
                raw.extend(chars.next());
            }
        }
        if !phrase && !negative && raw.eq_ignore_ascii_case("OR") {
            if !group.clauses.is_empty() {
                groups.push(std::mem::take(&mut group));
            }
            continue;
        }
        let literal = normalized(&raw);
        let significant = |w: &str| {
            !SEARCH_STOP_WORDS
                .split_ascii_whitespace()
                .any(|stop| stop == w)
        };
        if phrase {
            if words(&literal).any(significant) {
                group.add(
                    negative,
                    words(&literal)
                        .map(|w| stemmer.stem(w).into_owned())
                        .collect(),
                );
            }
        } else {
            for word in words(&literal).filter(|w| significant(w)) {
                group.add(negative, vec![stemmer.stem(word).into_owned()]);
            }
        }
    }
    if !group.clauses.is_empty() {
        groups.push(group);
    }
    groups
}
