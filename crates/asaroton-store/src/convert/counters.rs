//! The numbers that are handed out one after the other. They are carried over from where the
//! database keeps them, not from the highest number in use: a client may hold a position that no
//! row has any more, and it has to stay in the past.

/// The last number given out, in each series.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Counters {
    /// The streams of a sync position, in the order of [`STREAMS`].
    pub(super) streams: [i64; STREAMS.len()],
    /// The events from history count down from zero.
    pub(super) backfill: i64,
    /// The numbers of rows, in the order of [`ROWS`].
    pub(super) rows: [i64; ROWS.len()],
}

/// The name of each stream on `SQLite` and `MySQL`, and its sequence on PostgreSQL.
pub(super) const STREAMS: [(&str, &str); 7] = [
    ("events", "events_stream_seq"),
    ("account_data", "account_data_seq"),
    ("receipts", "receipts_seq"),
    ("to_device", "to_device_seq"),
    ("device_lists", "device_lists_seq"),
    ("thread_subscriptions", "thread_subscriptions_seq"),
    ("profile_updates", "profile_updates_seq"),
];

/// A table whose rows are numbered.
pub(super) struct Numbered {
    pub(super) table: &'static str,
    pub(super) sequence: &'static str,
    /// Whether `SQLite` remembers the number after its row is gone.
    pub(super) kept_on_sqlite: bool,
}

pub(super) const ROWS: [Numbered; 4] = [
    Numbered {
        table: "state_groups",
        sequence: "state_groups_id_seq",
        kept_on_sqlite: false,
    },
    Numbered {
        table: "federation_outbox",
        sequence: "federation_outbox_seq",
        kept_on_sqlite: true,
    },
    Numbered {
        table: "moderation_reports",
        sequence: "moderation_reports_id_seq",
        kept_on_sqlite: true,
    },
    Numbered {
        table: "support_reads",
        sequence: "support_reads_seq_seq",
        kept_on_sqlite: false,
    },
];

pub(super) const BACKFILL_SEQUENCE: &str = "events_backfill_seq";

impl Counters {
    /// The first series in which `target` does not go on where `self` ends.
    pub(super) fn difference(&self, target: &Self, exact: bool) -> Option<String> {
        let streams = STREAMS
            .iter()
            .zip(self.streams.iter().zip(&target.streams))
            .map(|((name, _), numbers)| (*name, numbers, true));
        let rows = ROWS
            .iter()
            .zip(self.rows.iter().zip(&target.rows))
            .map(|(row, numbers)| (row.table, numbers, exact || row.kept_on_sqlite));
        streams
            .chain([(
                "events from history",
                (&self.backfill, &target.backfill),
                true,
            )])
            .chain(rows)
            .find(|(_, (from, to), compared)| *compared && from != to)
            .map(|(name, (from, to), _)| format!("{name}: {from} became {to}"))
    }
}
