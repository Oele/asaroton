//! `scripts/test-convert.py` runs these with an empty database of each kind.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::json;

use super::{
    counters::BACKFILL_SEQUENCE,
    tables::{Column, Kind, LEFT_OUT},
    *,
};

fn url(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

/// `(table, column, nullable)`, without the columns that the database fills in itself.
async fn catalog(engine: &mut dyn Engine) -> Vec<(String, String, bool)> {
    let sql = match engine.backend() {
        Backend::Postgres => {
            "SELECT string_agg(table_name||' '||column_name||' '||is_nullable,',')
             FROM information_schema.columns WHERE table_schema='public' AND is_generated='NEVER'"
        }
        // Hidden columns are those of virtual tables, and generated ones.
        Backend::Sqlite => {
            "SELECT group_concat(m.name||' '||c.name||' '||CASE WHEN c.\"notnull\" THEN 'NO' ELSE 'YES' END)
             FROM sqlite_schema m JOIN pragma_table_xinfo(m.name) c
             WHERE m.type='table' AND c.hidden=0"
        }
        Backend::MySql => {
            "SELECT CONCAT('[',GROUP_CONCAT(table_name,' ',column_name,' ',is_nullable),']')
             FROM information_schema.columns
             WHERE table_schema=DATABASE() AND extra NOT LIKE '%GENERATED%'"
        }
    };
    if engine.backend() == Backend::MySql {
        engine
            .run("SET SESSION group_concat_max_len=1000000")
            .await
            .unwrap();
    }
    let all = engine.word(sql).await.unwrap().unwrap();
    all.trim_matches(['[', ']'])
        .split(',')
        .map(|entry| {
            let mut words = entry.split(' ').map(str::to_owned);
            let mut next = || words.next().unwrap();
            (next(), next(), next() == "YES")
        })
        .collect()
}

/// Every table and column of the schema is either carried over or left out on purpose.
async fn nothing_is_forgotten(engine: &mut dyn Engine) {
    let backend = engine.backend();
    let mut known: BTreeSet<(String, String)> = BTreeSet::new();
    let mut whole: BTreeSet<&str> = BTreeSet::new();
    for table in TABLES {
        let shape = table.shape(backend);
        let stored = table.stored(backend).to_owned();
        let mut add = |column: &str| known.insert((stored.clone(), column.to_owned()));
        for column in table.columns {
            if !table.inserted(backend) || !shape.skip.contains(&column.name) {
                add(column.name);
            }
        }
        for (column, _) in shape.add {
            add(column);
        }
    }
    for (table, column) in LEFT_OUT {
        if *column == "*" {
            whole.insert(table);
        } else {
            known.insert(((*table).to_owned(), (*column).to_owned()));
        }
    }
    let forgotten: Vec<_> = catalog(engine)
        .await
        .into_iter()
        .filter(|(table, column, _)| {
            // Numbers that only refer from one table to another in the same database.
            let internal = backend == Backend::MySql && column == "id";
            let carried = known.contains(&(table.clone(), column.clone()));
            !carried && !whole.contains(table.as_str()) && !internal
        })
        .collect();
    assert!(
        forgotten.is_empty(),
        "{}: not in the conversion: {forgotten:?}",
        backend.name()
    );
}

const N: i64 = 8;
/// Text that goes wrong when it is not carried exactly.
const ODD: &str = "Zoë \"quoted\" \\back\\slash\\u0041 ' 🦀\n\ttab\u{1} end  ";

fn event(n: i64) -> serde_json::Value {
    let (kind, content) = match n {
        0 => (
            "m.room.message",
            json!({"msgtype": "m.text", "body": format!("{ODD} https://example.org/a")}),
        ),
        1 => (
            "m.room.message",
            json!({"msgtype": "m.image", "body": "a picture", "url": "mxc://a/b",
            "m.relates_to": {"rel_type": "m.thread", "event_id": "$event0"}}),
        ),
        2 => ("m.room.name", json!({"name": "The running NAMES"})),
        3 => (
            "m.room.message",
            json!({"body": "* new", "msgtype": "m.text",
            "m.new_content": {"msgtype": "m.notice", "body": "new www.example.org/x"},
            "m.relates_to": {"rel_type": "m.replace", "event_id": "$event2"}}),
        ),
        // Redacted, rejected and soft-failed further down.
        4 => ("m.room.message", json!({})),
        5 => (
            "m.room.message",
            json!({"msgtype": "m.text", "body": "rejected"}),
        ),
        6 => (
            "m.room.message",
            json!({"msgtype": "m.text", "body": "soft-failed"}),
        ),
        _ => (
            "m.reaction",
            json!({"m.relates_to": {"rel_type": "m.annotation", "key": "👍", "event_id": "$event6"}}),
        ),
    };
    json!({"type": kind, "content": content, "sender": format!("@user{n}:example.org"),
        "room_id": format!("!room{}:example.org", n / 2), "origin_server_ts": 1_700_000_000_000_i64 + n})
}

/// A value for row `n` of a table. Whatever refers to another table refers to its row `n`; two
/// rows after each other share a room.
fn value(table: &str, column: Column, n: i64, nullable: bool) -> Value {
    let text = |text: &str| Value::Text(text.to_owned());
    let numbered = |prefix: &str| Value::Text(format!("{prefix}{n}"));
    let fixed = match (table, column.name) {
        ("events", "stream_ordering") => Value::Int(if n == 7 { -1 } else { n + 1 }),
        ("events", "json") => {
            let mut raw = event(n);
            raw["event_id"] = format!("$event{n}").into();
            // Written with spaces, which have to stay.
            Value::Text(serde_json::to_string_pretty(&raw).unwrap())
        }
        ("events", "original_json") if n == 4 => text("{ \"type\": \"m.room.message\" }"),
        ("events", "original_json") => Value::Null,
        ("events", "event_type") => text(event(n)["type"].as_str().unwrap()),
        ("events", "state_key") if n == 2 => text(""),
        ("events", "state_key") => Value::Null,
        ("events", "rejected") => Value::Bool(n == 5),
        ("events", "soft_failed") => Value::Bool(n == 6),
        ("events", "state_group") => Value::Int(n + 1),
        ("events", "topo") if n % 2 == 0 => Value::Null,
        ("state_groups", "id") | ("state_groups_state", "state_group") => Value::Int(n + 1),
        ("state_groups: predecessors", "id") => Value::Int(n + 1),
        // Also one that comes later in the table.
        ("state_groups: predecessors", "prev_group") => {
            Value::Int(if n % 2 == 0 { n + 2 } else { return Value::Null })
        }
        ("event_search: kept text", "value") => {
            let content = &event(n)["content"];
            match content.get("body").or(content.get("name")) {
                Some(kept) if n < 4 => text(kept.as_str().unwrap()),
                _ => Value::Null,
            }
        }
        // Both forms: what the client sent, and its own ID for an event.
        ("event_txn_ids", "is_echo") => Value::Bool(n % 2 == 0),
        ("account_email_proofs", "purpose") => text(if n % 2 == 0 { "verify" } else { "reset" }),
        ("account_email_proofs", "claimed") => Value::Bool(n == 1),
        ("account_email_proofs", "address") => numbered("proof@"),
        ("user_threepids" | "threepid_sessions", "medium") => text("email"),
        ("threepid_sessions", "purpose") => text("add"),
        ("registration_invitations", "digest") => Value::Text(format!("{n:064x}")),
        // Only in rows without an OAuth client.
        ("access_tokens" | "refresh_tokens", "legacy_oauth") => Value::Bool(n == 3),
        // JSON that is kept as it was written.
        ("key_backup_versions", "algorithm") | ("key_backup_keys", "session_data")
        | ("remote_server_keys", "key_json") => Value::Text(format!("{{ \"z\": {n},  \"a\": 1.0 }}")),
        ("invite_state", "state") => Value::Json(json!([{"type": "m.room.name", "n": n}]).to_string()),
        (_, "tries" | "failures" | "width" | "height") => Value::Int(n + 1),
        ("admin_account_types", "kind") => text("bot"),
        // An account can be erased more than once.
        ("erased_users", "user_id") => Value::Text(format!("@user{}:example.org", n / 2)),
        ("federation_outbox", "kind") => text(if n % 2 == 0 { "edu" } else { "pdu" }),
        ("federation_outbox", "event_id") if n % 2 == 1 => numbered("$event"),
        ("federation_outbox", "edu_json") => match n {
            0 => Value::Json(json!({"edu_type": "m.typing", "content": {"room_id": "!r:a", "user_id": "@u:a", "typing": true}}).to_string()),
            2 => Value::Json(json!({"edu_type": "m.presence", "content": {"push": [{"user_id": "@u:a", "presence": "online"}]}}).to_string()),
            4 => Value::Json(json!({"edu_type": "m.presence", "content": {"push": [{"user_id": "@u:a"}, {"user_id": "@v:a"}]}}).to_string()),
            6 => Value::Json(json!({"edu_type": "m.receipt", "content": {}}).to_string()),
            _ => Value::Null,
        },
        ("admin_room_tasks", "action") => text("delete"),
        ("admin_room_tasks", "status") => text("complete"),
        ("admin_room_tasks", "active_room" | "outcome" | "failure" | "task_owner") => Value::Null,
        ("moderation_reports", "kind") => text("event"),
        ("waiting_redactions", "reach") => text("server"),
        ("support_requests", "phase") => text("closed"),
        ("support_reads", "operation") => text("rooms"),
        ("lithostroton_store", "expires_at") if n > 0 => {
            Value::Int(1_798_054_030_123_457 + n)
        }
        ("lithostroton_store", "expires_at") => Value::Null,
        ("lithostroton_store", "value") => Value::Bytes(vec![0, 255, 39, 92, u8::try_from(n).unwrap()]),
        ("missing_events", "event_id") => numbered("$missing"),
        ("missing_events", "referenced_by") => numbered("$event"),
        ("room_memberships" | "current_state_events", "membership") => text("join"),
        ("federation_server_discovery", "port") => Value::Int(8448),
        // Only destinations with a state count as rows.
        ("federation_destinations", "failure_ts") => Value::Int(n + 1),
        ("key_backup_versions" | "key_backup_keys", "version") => Value::Int(n + 1),
        _ => Value::Null,
    };
    if fixed != Value::Null {
        return fixed;
    }
    let odd = [
        ("events", "original_json"),
        ("events", "state_key"),
        ("federation_outbox", "event_id"),
        ("federation_outbox", "edu_json"),
        ("lithostroton_store", "expires_at"),
        ("event_search: kept text", "value"),
    ];
    if nullable
        && (n % 3 == 0 || table == "admin_room_tasks" || odd.contains(&(table, column.name)))
    {
        return Value::Null;
    }
    match (column.name, column.kind) {
        (
            "user_id" | "sender" | "creator" | "target_user_id" | "signing_user_id" | "reporter",
            _,
        ) => Value::Text(format!("@user{n}:example.org")),
        ("room_id", _) => Value::Text(format!(
            "!room{}:example.org",
            match table {
                // One row for each room.
                "rooms" | "admin_room_blocks" => n,
                _ => n / 2,
            }
        )),
        ("event_id", _) => numbered("$event"),
        ("device_id", _) => numbered("DEVICE"),
        ("server_name" | "destination" | "origin", _) => Value::Text(format!("s{n}.example.org")),
        (_, Kind::Int) => Value::Int(1_700_000_000_000 + n),
        (_, Kind::Bool) => Value::Bool(n % 2 == 1),
        (_, Kind::Json) => {
            Value::Json(json!({"b": [1.5, 100, ODD, null], "a": {"n": n, "é": false}}).to_string())
        }
        (_, Kind::Bytes) => Value::Bytes(vec![1, 2, 3]),
        (
            "display_name"
            | "device_display_name"
            | "reason"
            | "last_failure"
            | "upload_name"
            | "state_key",
            _,
        ) => Value::Text(format!("{ODD}{n} ")),
        (name, Kind::Text) => Value::Text(format!("{name}{n}")),
    }
}

/// Put rows into every table of a fresh PostgreSQL database.
async fn fill(engine: &mut dyn Engine) {
    let nullable: BTreeMap<(String, String), bool> = catalog(engine)
        .await
        .into_iter()
        .map(|(table, column, nullable)| ((table, column), nullable))
        .collect();
    engine.run("DELETE FROM background_jobs").await.unwrap();
    let mut failed = Vec::new();
    for table in TABLES {
        let stored = table.stored(Backend::Postgres);
        let rows: Vec<Row> = (0..N)
            .map(|n| {
                let mut row: Row = table
                    .columns
                    .iter()
                    .map(|&column| {
                        let key = (stored.to_owned(), column.name.to_owned());
                        value(table.name, column, n, nullable.get(&key).copied().unwrap_or(false))
                    })
                    .collect();
                if table.name == "event_txn_ids" && row[4] == Value::Bool(true) {
                    row[2] = Value::Text(format!("client {ODD}"));
                }
                row
            })
            // Rows of a second pass only where there is something to add.
            .filter(|row| table.inserted(Backend::Postgres) || !row.contains(&Value::Null))
            .collect();
        let rows = if table.seeded && table.name != "background_jobs" {
            Vec::new()
        } else {
            rows
        };
        let (out, batches) = mpsc::channel(4);
        out.send(rows).await.unwrap();
        drop(out);
        let written = if table.seeded && table.name != "background_jobs" {
            Ok(Summary::default())
        } else {
            write_all(engine, table, batches).await
        };
        if let Err(error) = written {
            failed.push(format!("{}: {error}", table.name));
            engine.run("ROLLBACK").await.unwrap();
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    engine
        .set_counters(&Counters {
            streams: [120, 0, 130, 140, 150, 160, 170],
            backfill: -40,
            rows: [90, 1_700_000_000_500, 1_700_000_000_600, 1_700_000_000_700],
        })
        .await
        .unwrap();
}

/// Everything that PostgreSQL works out from the events, and the columns that only it has.
async fn derived(engine: &mut dyn Engine) -> String {
    engine
        .word(
            "SELECT (SELECT string_agg(r::text,E'\\n' ORDER BY r::text) FROM event_relations r)
                 ||(SELECT string_agg(s::text,E'\\n' ORDER BY s::text) FROM event_search s)
                 ||(SELECT string_agg(s::text,E'\\n' ORDER BY s::text) FROM sticky_events s)",
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
#[ignore = "requires two PostgreSQL databases and one MySQL 8.4 database, all empty"]
async fn a_round_trip_through_all_databases() {
    let dir = tempfile::tempdir().unwrap();
    let first = url("ASAROTON_CONVERT_TEST_POSTGRES");
    let last = url("ASAROTON_CONVERT_TEST_POSTGRES_BACK");
    let mysql = url("ASAROTON_CONVERT_TEST_MYSQL");
    let file = |name: &str| format!("sqlite://{}", dir.path().join(name).display());
    let (sqlite, spare) = (file("a.sqlite"), file("b.sqlite"));

    for url in [&first, &mysql, &spare] {
        prepare(url).await.unwrap();
        let mut engine = open(url).await.unwrap();
        nothing_is_forgotten(engine.as_mut()).await;
        engine.close().await.unwrap();
    }

    let mut engine = open(&first).await.unwrap();
    fill(engine.as_mut()).await;
    for table in TABLES {
        let rows = summarise(engine.as_mut(), table).await.unwrap().rows;
        assert!(rows > 0, "nothing to convert in {}", table.name);
    }
    let before = derived(engine.as_mut()).await;
    let counters = engine.counters().await.unwrap();
    // The import from Synapse leaves its sequences like this. They are at the same number.
    for (sequence, next) in [
        ("events_stream_seq", counters.streams[0] + 1),
        (BACKFILL_SEQUENCE, counters.backfill - 1),
    ] {
        let restart = format!("ALTER SEQUENCE {sequence} RESTART WITH {next}");
        engine.run(&restart).await.unwrap();
    }
    assert_eq!(engine.counters().await.unwrap(), counters);
    engine.close().await.unwrap();

    for (from, to) in [(&first, &sqlite), (&sqlite, &mysql), (&mysql, &last)] {
        let rows = convert(from, to, &|_| ()).await.unwrap_or_else(|error| {
            panic!("{from} to {to}: {error}");
        });
        assert!(rows > 400, "only {rows} rows");
        // A target is used once.
        let again = convert(from, to, &|_| ()).await.unwrap_err().to_string();
        assert!(again.contains("use an empty database"), "{again}");
    }

    differences_are_noticed(&first, &sqlite, &mysql).await;

    let mut engine = open(&last).await.unwrap();
    assert_eq!(derived(engine.as_mut()).await, before);
    let mut expected = counters.clone();
    // SQLite counts these on from the last row.
    expected.rows[0] = N;
    expected.rows[3] = 1_700_000_000_007;
    assert_eq!(engine.counters().await.unwrap(), expected);

    // The mark of an unfinished conversion keeps every store from opening the database.
    engine
        .run("INSERT INTO server_settings (name,value) VALUES ('conversion_unfinished','1')")
        .await
        .unwrap();
    engine.close().await.unwrap();
    for refused in [
        prepare(&last).await,
        convert(&last, &spare, &|_| ()).await.map(|_| ()),
    ] {
        let error = refused.unwrap_err().to_string();
        assert!(error.contains("conversion"), "{error}");
    }
}

async fn differences_are_noticed(source: &str, target: &str, spare: &str) {
    let mut from = open(source).await.unwrap();
    let mut to = open(target).await.unwrap();
    let mut copied = Vec::new();
    for table in TABLES {
        copied.push(summarise(from.as_mut(), table).await.unwrap());
    }
    let counters = from.counters().await.unwrap();
    compare(to.as_mut(), &copied, &counters).await.unwrap();
    for (change, expected) in [
        (
            "UPDATE receipts SET data='{}' WHERE user_id='@user1:example.org'",
            "table receipts",
        ),
        (
            "DELETE FROM event_auth WHERE event_id='$event3'",
            "table event_auth",
        ),
        (
            "UPDATE events SET json=json||' ' WHERE event_id='$event3'",
            "table events",
        ),
        (
            "UPDATE sync_stream_positions SET position=1 WHERE name='to_device'",
            "to_device: 140 became 1",
        ),
    ] {
        to.run(&format!("BEGIN; {change}")).await.unwrap();
        let error = compare(to.as_mut(), &copied, &counters).await.unwrap_err();
        assert!(error.to_string().contains(expected), "{change}: {error}");
        to.run("ROLLBACK").await.unwrap();
    }
    to.close().await.unwrap();

    // `target` is a SQLite file here.
    let user = crate::sqlite::SqliteStore::connect(target).await.unwrap();
    let error = convert(target, spare, &|_| ())
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("stop Asaroton"), "{error}");
    drop(user);
    let missing = format!("{target}.missing");
    let error = convert(&missing, spare, &|_| ())
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("there is no source database"), "{error}");
    assert!(!std::path::Path::new(missing.strip_prefix("sqlite://").unwrap()).exists());

    // MySQL cannot hold a link of an event that is not there. Nothing is written then, so the
    // spare database, which is in use, does not come into it.
    from.run("INSERT INTO event_edges (event_id,prev_event_id) VALUES ('$gone','$event1')")
        .await
        .unwrap();
    from.run("INSERT INTO state_groups (id,room_id,prev_group) VALUES (80,'!room1:example.org',NULL),(81,'!room2:example.org',80)")
        .await
        .unwrap();
    let error = check_references(from.as_mut())
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("1 rows of state_groups") && error.contains("for the same room"),
        "{error}"
    );
    from.run("DELETE FROM state_groups WHERE id IN (80,81)")
        .await
        .unwrap();
    from.close().await.unwrap();
    let error = convert(source, spare, &|_| ())
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("1 rows of event_edges") && error.contains("$gone"),
        "{error}"
    );
}
