//! The SQL for one table of one database.

use super::tables::{Column, Kind, Shape, Table};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Backend {
    Postgres,
    Sqlite,
    MySql,
}

impl Backend {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Postgres => "PostgreSQL",
            Self::Sqlite => "SQLite",
            Self::MySql => "MySQL",
        }
    }
}

impl Table {
    pub(super) fn shape(&self, backend: Backend) -> &Shape {
        match backend {
            Backend::Postgres => &self.postgres,
            Backend::Sqlite => &self.sqlite,
            Backend::MySql => &self.mysql,
        }
    }

    /// The name of the table that holds the rows.
    pub(super) fn stored(&self, backend: Backend) -> &'static str {
        self.shape(backend).table.unwrap_or(self.name)
    }

    /// Whether the rows are put into a table of their own, not added to those of another one.
    #[cfg(feature = "mysql")]
    pub(super) fn inserted(&self, backend: Backend) -> bool {
        self.shape(backend).write.is_none()
    }

    /// The query for all rows, with the columns in their logical order.
    pub(super) fn select(&self, backend: Backend) -> String {
        let shape = self.shape(backend);
        let columns: Vec<String> = self
            .columns
            .iter()
            .map(|column| {
                let own = format!("t.{}", column.name);
                let from = shape
                    .read
                    .iter()
                    .find(|(name, _)| *name == column.name)
                    .map_or(own.as_str(), |(_, sql)| sql);
                match (backend, column.kind) {
                    (Backend::Postgres, Kind::Int) => format!("({from})::int8"),
                    (Backend::Postgres, Kind::Text | Kind::Json) => format!("({from})::text"),
                    _ => from.to_owned(),
                }
            })
            .collect();
        let filter = if shape.filter.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", shape.filter)
        };
        format!(
            "SELECT {} FROM {} t {}{filter}",
            columns.join(","),
            self.stored(backend),
            shape.read_joins
        )
    }

    /// The columns of a row as it is written: the logical ones and the derived ones.
    fn written(&self, backend: Backend) -> Vec<Column> {
        let derived = self.shape(backend).derived.map_or(&[][..], |d| d.columns);
        self.columns.iter().chain(derived).copied().collect()
    }

    /// The statements that write a batch of rows.
    pub(super) fn writes(&self, backend: Backend) -> Vec<Write> {
        let shape = self.shape(backend);
        let main = shape
            .write
            .map_or_else(|| self.insert(backend), str::to_owned);
        let statement = |sql: &str, main| Write::new(sql, main, &self.written(backend));
        shape
            .before
            .iter()
            .map(|sql| statement(sql, false))
            .chain([statement(&main, true)])
            .chain(shape.after.iter().map(|sql| statement(sql, false)))
            .collect()
    }

    fn insert(&self, backend: Backend) -> String {
        let shape = self.shape(backend);
        let own = self
            .columns
            .iter()
            .filter(|column| !shape.skip.contains(&column.name))
            .map(|column| {
                let value = match (backend, column.kind) {
                    (Backend::Postgres, Kind::Json) => format!("v.{}::jsonb", column.name),
                    // JSON has no bytes: they travel in hexadecimal.
                    (Backend::MySql, Kind::Bytes) => format!("UNHEX(v.{})", column.name),
                    _ => format!("v.{}", column.name),
                };
                (column.name, value)
            });
        let added = shape
            .add
            .iter()
            .map(|(name, sql)| (*name, (*sql).to_owned()));
        // One column is called `key`, which MySQL takes for its own word.
        let quote = if backend == Backend::MySql { "`" } else { "" };
        let (names, values): (Vec<_>, Vec<_>) = own
            .chain(added)
            .map(|(name, value)| (format!("{quote}{name}{quote}"), value))
            .unzip();
        format!(
            "INSERT INTO {} ({}) SELECT {} FROM {{v}} {}",
            self.stored(backend),
            names.join(","),
            values.join(","),
            shape.write_joins
        )
    }
}

/// A statement over a batch of rows, with `{v}` where the rows go.
pub(super) struct Write {
    sql: String,
    /// Has to write exactly as many rows as it is given.
    pub(super) main: bool,
    /// The columns it uses, with their place in the row.
    pub(super) columns: Vec<(usize, Column)>,
}

impl Write {
    fn new(sql: &str, main: bool, written: &[Column]) -> Self {
        Self {
            sql: sql.to_owned(),
            main,
            columns: written
                .iter()
                .copied()
                .enumerate()
                .filter(|(_, column)| uses(sql, column.name))
                .collect(),
        }
    }

    /// The statement with the rows' source filled in.
    pub(super) fn with(&self, source: &str) -> String {
        self.sql.replace("{v}", source)
    }

    pub(super) fn names(&self) -> String {
        let names: Vec<&str> = self.columns.iter().map(|(_, column)| column.name).collect();
        names.join(",")
    }
}

/// Whether the SQL mentions `v.<name>`.
fn uses(sql: &str, name: &str) -> bool {
    let word = |c: char| c.is_ascii_alphanumeric() || c == '_';
    let wanted = format!("v.{name}");
    sql.match_indices(&wanted)
        .any(|(at, _)| !sql[..at].ends_with(word) && !sql[at + wanted.len()..].starts_with(word))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_column_is_used_by_its_whole_name() {
        assert!(uses("SELECT v.user_id,1", "user_id"));
        assert!(uses("UNHEX(SHA2(v.user_id,256))", "user_id"));
        assert!(!uses("SELECT v.user_id_hash", "user_id"));
        assert!(!uses("SELECT rev.user_id", "user_id"));
    }
}
