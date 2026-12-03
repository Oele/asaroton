//! A guard for the files a stopping server leaves for the next one (sliding sync connections,
//! presence): a test fingerprints the definitions of everything such a file holds and fails
//! until the file's format version is bumped with them.

use sha2::{Digest as _, Sha256};

/// The definitions of `types`, found in `sources`, without comments and indentation.
fn definitions(sources: &[&str], types: &[&str]) -> String {
    let mut text = String::new();
    for name in types {
        let found = sources.iter().find_map(|src| {
            let lines: Vec<&str> = src.lines().collect();
            let start = lines.iter().position(|l| {
                let l = l
                    .trim_start_matches("pub(crate) ")
                    .trim_start_matches("pub ");
                ["struct ", "enum ", "type "].iter().any(|kw| {
                    l.strip_prefix(kw).is_some_and(|rest| {
                        rest.strip_prefix(name)
                            .is_some_and(|after| after.starts_with([' ', '{', '(', '<', ';']))
                    })
                })
            })?;
            let end = if lines[start].trim_end().ends_with(';') {
                start
            } else {
                start + lines[start..].iter().position(|l| *l == "}")?
            };
            Some(
                lines[start..=end]
                    .iter()
                    .map(|l| l.trim())
                    .filter(|l| !l.starts_with("//"))
                    .collect::<Vec<_>>()
                    .join(" "),
            )
        });
        text.push_str(&found.unwrap_or_else(|| panic!("definition of {name} not found")));
        text.push('\n');
    }
    text
}

/// Fails unless the definitions' fingerprint (the first 16 hex digits of their SHA-256) is
/// the last one in `history`, recorded there for `format`, the version the file is written
/// with. `history` lists every format with its fingerprint, oldest first: a change to what the
/// file holds gets a new line with the next version, and `format` (at `version_at`) follows.
pub(crate) fn assert_current(
    sources: &[&str],
    types: &[&str],
    format: u32,
    history: &[(u32, &str)],
    version_at: &str,
) {
    let text = definitions(sources, types);
    let digest = format!("{:x}", Sha256::digest(text.as_bytes()));
    assert!(
        history
            .windows(2)
            .all(|w| w[0].0 < w[1].0 && w[0].1 != w[1].1),
        "the history must go up one version per change"
    );
    assert_eq!(
        history.last().copied(),
        Some((format, &digest[..16])),
        "what a saved file holds has changed: add ({next}, \"{fp}\") to the history and set \
         {version_at} to {next}\n{text}",
        next = history.last().map_or(1, |h| h.0 + 1),
        fp = &digest[..16],
    );
}
