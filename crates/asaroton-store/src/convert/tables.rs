//! Every table with content, in one logical shape, and where each database keeps it.
//!
//! The logical shape is PostgreSQL's, without what can be derived. `SQLite` has nearly the same
//! tables. `MySQL` refers to users, rooms, events and the like by internal numbers, which differ
//! from one database to the next, so there the numbers are turned into Matrix IDs when reading
//! and looked up when writing.
//!
//! The tables are listed in the order they are written: what is referred to comes first.

use super::derive;

/// How a value is carried from one database to the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Int,
    Bool,
    Text,
    /// JSON that a database may write differently (spaces, the order of keys): compared by value.
    Json,
    Bytes,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Column {
    pub(super) name: &'static str,
    pub(super) kind: Kind,
}

const fn int(name: &'static str) -> Column {
    Column {
        name,
        kind: Kind::Int,
    }
}
const fn flag(name: &'static str) -> Column {
    Column {
        name,
        kind: Kind::Bool,
    }
}
const fn text(name: &'static str) -> Column {
    Column {
        name,
        kind: Kind::Text,
    }
}
const fn json(name: &'static str) -> Column {
    Column {
        name,
        kind: Kind::Json,
    }
}
const fn bytes(name: &'static str) -> Column {
    Column {
        name,
        kind: Kind::Bytes,
    }
}

/// Where one database keeps a logical table. In the SQL, `t` is the table read from and `v` the
/// rows being written, `{v}` in a full statement.
pub(super) struct Shape {
    /// The table's name in the database, if it differs from the logical name.
    pub(super) table: Option<&'static str>,
    /// Expressions for the columns that are not read as `t.<name>`.
    pub(super) read: &'static [(&'static str, &'static str)],
    pub(super) read_joins: &'static str,
    /// Which rows count. The rest is not carried over.
    pub(super) filter: &'static str,
    /// Logical columns that are not written under their own name.
    pub(super) skip: &'static [&'static str],
    /// Columns to write besides the logical ones, with their expressions.
    pub(super) add: &'static [(&'static str, &'static str)],
    pub(super) write_joins: &'static str,
    /// Values worked out here from each row before it is written, available as `v.<name>`.
    pub(super) derived: Option<&'static derive::Derived>,
    pub(super) before: &'static [&'static str],
    /// Replaces the INSERT.
    pub(super) write: Option<&'static str>,
    pub(super) after: &'static [&'static str],
}

const SAME: Shape = Shape {
    table: None,
    read: &[],
    read_joins: "",
    filter: "",
    skip: &[],
    add: &[],
    write_joins: "",
    derived: None,
    before: &[],
    write: None,
    after: &[],
};

pub(super) struct Table {
    pub(super) name: &'static str,
    pub(super) columns: &'static [Column],
    /// Filled by the migrations: emptied before the rows are written.
    pub(super) seeded: bool,
    pub(super) postgres: Shape,
    pub(super) sqlite: Shape,
    pub(super) mysql: Shape,
}

const fn plain(name: &'static str, columns: &'static [Column]) -> Table {
    Table {
        name,
        columns,
        seeded: false,
        postgres: SAME,
        sqlite: SAME,
        mysql: SAME,
    }
}
const fn seeded(name: &'static str, columns: &'static [Column]) -> Table {
    Table {
        name,
        columns,
        seeded: true,
        postgres: SAME,
        sqlite: SAME,
        mysql: SAME,
    }
}
const fn on_mysql(name: &'static str, columns: &'static [Column], mysql: Shape) -> Table {
    Table {
        name,
        columns,
        seeded: false,
        postgres: SAME,
        sqlite: SAME,
        mysql,
    }
}

const BY_USER: Shape = Shape {
    read: &[("user_id", "u.user_id")],
    read_joins: "JOIN users u ON u.id=t.user_pk",
    skip: &["user_id"],
    add: &[("user_pk", "u.id")],
    write_joins: "STRAIGHT_JOIN users u ON u.user_hash=UNHEX(SHA2(v.user_id,256))",
    ..SAME
};
const BY_DEVICE_JOIN: &str = "STRAIGHT_JOIN users u ON u.user_hash=UNHEX(SHA2(v.user_id,256))
     STRAIGHT_JOIN devices d ON d.user_pk=u.id AND d.device_hash=UNHEX(SHA2(v.device_id,256))";
const BY_EVENT_JOIN: &str = "STRAIGHT_JOIN events e ON e.event_hash=UNHEX(SHA2(v.event_id,256))";
const BY_EVENT: Shape = Shape {
    read: &[("event_id", "e.event_id")],
    read_joins: "JOIN events e ON e.id=t.event_pk",
    skip: &["event_id"],
    add: &[("event_pk", "e.id")],
    write_joins: BY_EVENT_JOIN,
    ..SAME
};
/// By event, in the event's own room.
const BY_ROOM_EVENT: Shape = Shape {
    read: &[("event_id", "e.event_id"), ("room_id", "r.room_id")],
    read_joins: "JOIN events e ON e.id=t.event_pk JOIN rooms r ON r.id=t.room_pk",
    skip: &["event_id", "room_id"],
    add: &[("event_pk", "e.id"), ("room_pk", "e.room_pk")],
    write_joins: BY_EVENT_JOIN,
    ..SAME
};
const BY_ROOM: Shape = Shape {
    read: &[("room_id", "r.room_id")],
    read_joins: "JOIN rooms r ON r.id=t.room_pk",
    skip: &["room_id"],
    add: &[("room_pk", "r.id")],
    write_joins: "STRAIGHT_JOIN rooms r ON r.room_hash=UNHEX(SHA2(v.room_id,256))",
    ..SAME
};
const BY_KEY_SCOPE: Shape = Shape {
    read: &[
        ("user_id", "s.user_id"),
        ("device_id", "s.device_id"),
        ("algorithm", "s.algorithm"),
    ],
    read_joins: "JOIN one_time_key_scopes s ON s.scope_id=t.scope_id",
    skip: &["user_id", "device_id", "algorithm"],
    add: &[("scope_id", "s.scope_id")],
    write_joins: "STRAIGHT_JOIN one_time_key_scopes s ON s.user_hash=UNHEX(SHA2(v.user_id,256))
         AND s.device_hash=UNHEX(SHA2(v.device_id,256))
         AND s.algorithm_hash=UNHEX(SHA2(v.algorithm,256))",
    before: &[
        "INSERT INTO one_time_key_scopes (user_id,device_id,algorithm)
         SELECT DISTINCT v.user_id,v.device_id,v.algorithm FROM {v}
         LEFT JOIN one_time_key_scopes s ON s.user_hash=UNHEX(SHA2(v.user_id,256))
          AND s.device_hash=UNHEX(SHA2(v.device_id,256))
          AND s.algorithm_hash=UNHEX(SHA2(v.algorithm,256))
         WHERE s.scope_id IS NULL",
    ],
    ..SAME
};

/// `MySQL` has a row for every destination that something refers to. One without any state means
/// the same as none.
const KNOWN_DESTINATION: &str = "t.failure_ts IS NOT NULL OR t.retry_last_ts IS NOT NULL
     OR t.retry_interval_ms<>0 OR t.last_successful_ts IS NOT NULL OR t.last_failure IS NOT NULL";
/// Only which events have their text kept is carried over: the text itself is in the event.
const KEPT_TEXT: &str = "t.value IS NOT NULL AND EXISTS (SELECT 1 FROM events e
     WHERE e.event_id=t.event_id AND NOT e.rejected AND NOT e.soft_failed
       AND e.original_json IS NULL)";
/// The other two remove a row with its event. `PostgreSQL` can keep one, if the job that goes through
/// the events of before wrote it while the event was purged.
const STORED_EVENT: &str = "EXISTS (SELECT 1 FROM events e WHERE e.event_id=t.event_id)";
/// Messages to a device that is gone are never delivered.
const FOR_A_DEVICE: &str = "EXISTS (SELECT 1 FROM devices d
     WHERE d.user_id=t.user_id AND d.device_id=t.device_id)";
const NOT_THE_MARKER: &str = "t.name<>'conversion_unfinished'";

pub(super) static TABLES: &[Table] = &[
    plain(
        "server_signing_keys",
        &[
            text("key_id"),
            text("seed_b64"),
            int("created_ts"),
            int("expired_ts"),
        ],
    ),
    plain(
        "remote_server_keys",
        &[
            text("server_name"),
            text("key_id"),
            text("verify_key_b64"),
            int("valid_until_ts"),
            int("expired_ts"),
            int("fetched_ts"),
            text("fetched_from"),
            text("key_json"),
        ],
    ),
    Table {
        name: "server_settings",
        columns: &[text("name"), text("value")],
        seeded: false,
        postgres: Shape {
            filter: NOT_THE_MARKER,
            ..SAME
        },
        sqlite: Shape {
            filter: NOT_THE_MARKER,
            ..SAME
        },
        mysql: Shape {
            filter: NOT_THE_MARKER,
            ..SAME
        },
    },
    // Accounts and their devices.
    on_mysql(
        "users",
        &[
            text("user_id"),
            text("password_hash"),
            text("display_name"),
            text("avatar_url"),
            flag("is_admin"),
            flag("is_guest"),
            flag("is_deactivated"),
            text("appservice_id"),
            int("created_ts"),
            json("profile_fields"),
            flag("is_locked"),
            flag("is_suspended"),
            int("credential_version"),
            flag("email_signup"),
        ],
        Shape {
            read: &[(
                "email_signup",
                "EXISTS (SELECT 1 FROM registration_email_signups s WHERE s.user_pk=t.id)",
            )],
            skip: &["email_signup"],
            after: &["INSERT INTO registration_email_signups (user_pk)
                 SELECT u.id FROM {v} STRAIGHT_JOIN users u
                 ON u.user_hash=UNHEX(SHA2(v.user_id,256)) WHERE v.email_signup=1"],
            ..SAME
        },
    ),
    on_mysql(
        "devices",
        &[
            text("user_id"),
            text("device_id"),
            text("display_name"),
            int("created_ts"),
            int("last_seen_ts"),
            text("last_seen_ip"),
            text("last_seen_user_agent"),
            flag("hidden"),
            text("oauth_client_id"),
            text("oauth_scope"),
        ],
        BY_USER,
    ),
    on_mysql(
        "refresh_tokens",
        &[
            text("token"),
            text("user_id"),
            text("device_id"),
            int("created_ts"),
            int("expires_ts"),
            text("next_token"),
            text("oauth_client_id"),
            text("oauth_scope"),
            flag("legacy_oauth"),
        ],
        BY_USER,
    ),
    on_mysql(
        "access_tokens",
        &[
            text("token"),
            text("user_id"),
            text("device_id"),
            int("created_ts"),
            int("expires_ts"),
            text("refresh_token"),
            text("puppets_user_id"),
            text("oauth_client_id"),
            text("oauth_scope"),
            flag("legacy_oauth"),
        ],
        BY_USER,
    ),
    on_mysql(
        "dehydrated_devices",
        &[
            text("user_id"),
            text("device_id"),
            json("device_data"),
            int("created_ts"),
        ],
        Shape {
            read: &[("user_id", "u.user_id"), ("device_id", "d.device_id")],
            read_joins: "JOIN users u ON u.id=t.user_pk JOIN devices d ON d.id=t.device_pk",
            skip: &["user_id", "device_id"],
            add: &[("user_pk", "u.id"), ("device_pk", "d.id")],
            write_joins: BY_DEVICE_JOIN,
            ..SAME
        },
    ),
    // Before the proofs: an address that is attached to an account ends its proofs.
    on_mysql(
        "user_threepids",
        &[
            text("user_id"),
            text("medium"),
            text("address"),
            int("validated_at"),
            int("added_at"),
        ],
        BY_USER,
    ),
    on_mysql(
        "account_email_proofs",
        &[
            text("digest"),
            text("purpose"),
            text("user_id"),
            text("address"),
            int("credential_version"),
            int("expires_ts"),
            flag("claimed"),
        ],
        BY_USER,
    ),
    plain(
        "threepid_sessions",
        &[
            text("sid"),
            text("client_secret"),
            text("medium"),
            text("address"),
            text("token_hash"),
            int("send_attempt"),
            text("next_link"),
            int("created_ts"),
            int("last_sent_ts"),
            int("expires_ts"),
            int("validated_at"),
            int("failures"),
            text("purpose"),
        ],
    ),
    on_mysql(
        "external_oidc_identities",
        &[text("issuer"), text("subject"), text("user_id")],
        BY_USER,
    ),
    on_mysql(
        "registration_terms_acceptances",
        &[
            text("user_id"),
            text("version"),
            text("url"),
            int("accepted_ts"),
        ],
        BY_USER,
    ),
    plain(
        "registration_invitations",
        &[text("digest"), int("expires_ts")],
    ),
    plain(
        "admin_registration_tokens",
        &[
            text("digest"),
            text("token"),
            int("uses_allowed"),
            int("expiry_time"),
            int("completed"),
        ],
    ),
    plain(
        "admin_registration_claims",
        &[text("session_hash"), text("digest"), int("expires_ts")],
    ),
    on_mysql(
        "admin_account_validity",
        &[text("user_id"), int("deadline")],
        BY_USER,
    ),
    on_mysql(
        "account_renewals",
        &[
            text("user_id"),
            int("sent_for"),
            int("retry_after"),
            text("token_digest"),
            text("recipient"),
            int("address_added"),
            int("token_deadline"),
            int("token_expires"),
        ],
        BY_USER,
    ),
    on_mysql(
        "admin_account_types",
        &[text("user_id"), text("kind")],
        BY_USER,
    ),
    on_mysql("admin_shadow_bans", &[text("user_id")], BY_USER),
    plain(
        "admin_account_rates",
        &[
            text("user_id"),
            int("messages_per_second"),
            int("burst_count"),
        ],
    ),
    plain(
        "admin_experimental_flags",
        &[text("user_id"), flag("msc3881")],
    ),
    plain(
        "erased_users",
        &[text("user_id"), int("erased_at"), int("erased_ts")],
    ),
    plain(
        "unfinished_departures",
        &[text("user_id"), flag("erase"), int("since_ts")],
    ),
    plain(
        "unfinished_profiles",
        &[
            text("user_id"),
            int("events_at"),
            int("change_no"),
            int("since_ts"),
        ],
    ),
    plain(
        "gone_rooms",
        &[
            text("user_id"),
            text("room_id"),
            text("room_version"),
            text("event_id"),
            // Signed: byte for byte.
            text("json"),
            int("stream_ordering"),
            int("deleted_ts"),
        ],
    ),
    plain(
        "openid_tokens",
        &[
            text("token"),
            text("user_id"),
            text("device_id"),
            text("audience"),
            int("expires_ts"),
        ],
    ),
    plain(
        "account_data",
        &[
            text("user_id"),
            text("room_id"),
            text("data_type"),
            json("content"),
            int("stream_id"),
        ],
    ),
    plain(
        "push_rules",
        &[text("user_id"), json("ruleset"), int("stream_id")],
    ),
    plain(
        "pushers",
        &[
            text("user_id"),
            text("app_id"),
            text("pushkey"),
            text("kind"),
            text("app_display_name"),
            text("device_display_name"),
            text("profile_tag"),
            text("lang"),
            json("data"),
            int("created_ts"),
            text("access_token"),
            flag("pusher_enabled"),
            text("pusher_device_id"),
        ],
    ),
    plain(
        "filters",
        &[text("user_id"), int("filter_id"), json("filter_json")],
    ),
    plain(
        "profile_updates",
        &[text("user_id"), text("field_id"), int("stream_id")],
    ),
    Table {
        name: "lithostroton_store",
        columns: &[
            text("kind"),
            text("key"),
            bytes("value"),
            // Seconds since 1970 as a floating number, or a timestamp: carried in microseconds.
            int("expires_at"),
        ],
        seeded: false,
        postgres: Shape {
            read: &[(
                "expires_at",
                "round(extract(epoch FROM t.expires_at)*1000000)",
            )],
            skip: &["expires_at"],
            add: &[(
                "expires_at",
                "'epoch'::timestamptz + v.expires_at * interval '1 microsecond'",
            )],
            ..SAME
        },
        sqlite: Shape {
            read: &[(
                "expires_at",
                "CAST(round(t.expires_at*1000000) AS INTEGER)",
            )],
            skip: &["expires_at"],
            add: &[("expires_at", "v.expires_at/1000000.0")],
            ..SAME
        },
        mysql: Shape {
            read: &[(
                "expires_at",
                "CAST(ROUND(t.expires_at*1000000) AS SIGNED)",
            )],
            skip: &["expires_at"],
            add: &[("expires_at", "v.expires_at/1000000e0")],
            ..SAME
        },
    },
    // End-to-end encryption.
    plain(
        "device_keys",
        &[
            text("user_id"),
            text("device_id"),
            json("key_json"),
            int("updated_ts"),
        ],
    ),
    plain(
        "cross_signing_keys",
        &[
            text("user_id"),
            text("key_type"),
            json("key_json"),
            int("updated_ts"),
        ],
    ),
    plain(
        "key_signatures",
        &[
            text("target_user_id"),
            text("target_key_id"),
            text("signing_user_id"),
            text("signing_key_id"),
            text("signature"),
        ],
    ),
    on_mysql(
        "one_time_keys",
        &[
            text("user_id"),
            text("device_id"),
            text("algorithm"),
            text("key_id"),
            json("key_json"),
            int("created_ts"),
            int("claimed_ts"),
        ],
        BY_KEY_SCOPE,
    ),
    on_mysql(
        "fallback_keys",
        &[
            text("user_id"),
            text("device_id"),
            text("algorithm"),
            text("key_id"),
            json("key_json"),
            flag("used"),
        ],
        BY_KEY_SCOPE,
    ),
    on_mysql(
        "key_backup_versions",
        &[
            text("user_id"),
            int("version"),
            text("algorithm"),
            int("etag"),
            flag("deleted"),
        ],
        Shape {
            read: &[("user_id", "u.user_id")],
            read_joins: "JOIN key_backup_users u ON u.id=t.user_pk",
            skip: &["user_id"],
            add: &[("user_pk", "u.id")],
            write_joins: "STRAIGHT_JOIN key_backup_users u
                 ON u.user_hash=UNHEX(SHA2(v.user_id,256))",
            before: &[
                "INSERT INTO key_backup_users (user_id,last_version)
                 SELECT n.user_id,n.version FROM
                     (SELECT v.user_id AS user_id,MAX(v.version) AS version FROM {v}
                      GROUP BY v.user_id) n
                 ON DUPLICATE KEY UPDATE
                     last_version=GREATEST(key_backup_users.last_version,n.version)",
            ],
            ..SAME
        },
    ),
    on_mysql(
        "key_backup_keys",
        &[
            text("user_id"),
            int("version"),
            text("room_id"),
            text("session_id"),
            int("first_message_index"),
            int("forwarded_count"),
            flag("is_verified"),
            text("session_data"),
        ],
        Shape {
            read: &[("user_id", "u.user_id"), ("version", "b.version")],
            read_joins: "JOIN key_backup_versions b ON b.id=t.version_pk
                 JOIN key_backup_users u ON u.id=b.user_pk",
            skip: &["user_id", "version"],
            add: &[("version_pk", "b.id")],
            write_joins: "STRAIGHT_JOIN key_backup_users u
                 ON u.user_hash=UNHEX(SHA2(v.user_id,256))
                 STRAIGHT_JOIN key_backup_versions b ON b.user_pk=u.id AND b.version=v.version",
            ..SAME
        },
    ),
    plain(
        "device_list_changes",
        &[
            int("stream_id"),
            text("user_id"),
            text("device_id"),
            int("changed_ts"),
            text("only_for"),
        ],
    ),
    Table {
        name: "to_device_messages",
        columns: &[
            int("stream_id"),
            text("user_id"),
            text("device_id"),
            text("sender"),
            text("event_type"),
            json("content"),
            int("created_ts"),
        ],
        seeded: false,
        postgres: Shape {
            filter: FOR_A_DEVICE,
            ..SAME
        },
        sqlite: Shape {
            filter: FOR_A_DEVICE,
            ..SAME
        },
        mysql: Shape {
            read: &[("user_id", "u.user_id"), ("device_id", "d.device_id")],
            read_joins: "JOIN devices d ON d.id=t.device_pk JOIN users u ON u.id=d.user_pk",
            skip: &["user_id", "device_id"],
            add: &[("device_pk", "d.id")],
            write_joins: BY_DEVICE_JOIN,
            ..SAME
        },
    },
    // Rooms: the state groups first without their predecessors, which may come later in the
    // table, then the events, then what refers to either.
    plain(
        "rooms",
        &[
            text("room_id"),
            text("room_version"),
            text("creator"),
            flag("is_public"),
            int("created_ts"),
        ],
    ),
    plain(
        "room_aliases",
        &[
            text("alias"),
            text("room_id"),
            text("creator"),
            int("created_ts"),
        ],
    ),
    on_mysql("state_groups", &[int("id"), text("room_id")], BY_ROOM),
    Table {
        name: "state_groups: predecessors",
        columns: &[int("id"), int("prev_group")],
        seeded: false,
        postgres: Shape {
            table: Some("state_groups"),
            filter: "t.prev_group IS NOT NULL",
            write: Some(
                "UPDATE state_groups SET prev_group=v.prev_group FROM {v} WHERE state_groups.id=v.id",
            ),
            ..SAME
        },
        sqlite: Shape {
            table: Some("state_groups"),
            filter: "t.prev_group IS NOT NULL",
            write: Some(
                "UPDATE state_groups SET prev_group=v.prev_group FROM {v} WHERE state_groups.id=v.id",
            ),
            ..SAME
        },
        mysql: Shape {
            table: Some("state_groups"),
            filter: "t.prev_group IS NOT NULL",
            write: Some(
                "UPDATE {v} STRAIGHT_JOIN state_groups s ON s.id=v.id SET s.prev_group=v.prev_group",
            ),
            ..SAME
        },
    },
    Table {
        name: "events",
        columns: &[
            int("stream_ordering"),
            text("event_id"),
            text("room_id"),
            text("event_type"),
            text("state_key"),
            text("sender"),
            int("origin_server_ts"),
            int("depth"),
            int("topo"),
            int("received_ts"),
            // Signed: byte for byte.
            text("json"),
            text("original_json"),
            int("state_group"),
            flag("rejected"),
            flag("soft_failed"),
            flag("outlier"),
        ],
        seeded: false,
        postgres: Shape {
            read: &[("topo", "COALESCE(t.topo,t.depth)")],
            derived: Some(&derive::POSTGRES_EVENT),
            after: &[
                "INSERT INTO event_relations (event_id,room_id,relates_to,rel_type,event_type,
                     sender,origin_server_ts,stream_ordering)
                 SELECT v.event_id,v.room_id,v.rel_target,v.rel_type,v.event_type,
                     v.sender,v.origin_server_ts,v.stream_ordering
                 FROM {v} WHERE v.rel_target IS NOT NULL",
                "INSERT INTO event_search (event_id,room_id,stream_ordering,origin_server_ts,vector)
                 SELECT v.event_id,v.room_id,v.stream_ordering,v.origin_server_ts,
                     to_tsvector('english',v.search_text)
                 FROM {v} WHERE v.search_text IS NOT NULL",
            ],
            ..SAME
        },
        // Relations are generated columns, the search index is kept by triggers.
        sqlite: Shape {
            read: &[("topo", "COALESCE(t.topo,t.depth)")],
            ..SAME
        },
        mysql: Shape {
            derived: Some(&derive::MYSQL_EVENT),
            after: &[
                "INSERT INTO event_relations (event_pk,target_id,relation_type)
                 SELECT e.id,v.rel_target,v.rel_type FROM {v}
                 STRAIGHT_JOIN events e ON e.event_hash=UNHEX(SHA2(v.event_id,256))
                 WHERE v.rel_target IS NOT NULL",
                "INSERT INTO event_search (event_pk,msgtype,has_url,has_link)
                 SELECT e.id,v.search_msgtype,v.search_url,v.search_link FROM {v}
                 STRAIGHT_JOIN events e ON e.event_hash=UNHEX(SHA2(v.event_id,256))
                 WHERE v.search_terms IS NOT NULL",
                "INSERT INTO event_search_terms (event_pk,position,term_hash)
                 SELECT e.id,w.ord-1,UNHEX(SHA2(CAST(w.term AS BINARY),256)) FROM {v}
                 STRAIGHT_JOIN events e ON e.event_hash=UNHEX(SHA2(v.event_id,256))
                 STRAIGHT_JOIN JSON_TABLE(v.search_terms,'$[*]' COLUMNS(ord FOR ORDINALITY,
                     term LONGTEXT CHARACTER SET utf8mb4 PATH '$')) w
                 WHERE v.search_terms IS NOT NULL",
            ],
            ..BY_ROOM
        },
    },
    Table {
        name: "event_search: kept text",
        columns: &[text("event_id"), text("value")],
        seeded: false,
        postgres: Shape {
            table: Some("event_search"),
            filter: KEPT_TEXT,
            write: Some(
                "UPDATE event_search SET value=v.value FROM {v} WHERE event_search.event_id=v.event_id",
            ),
            ..SAME
        },
        sqlite: Shape {
            table: Some("event_search"),
            filter: KEPT_TEXT,
            write: Some(
                "UPDATE event_search SET value=v.value FROM {v} WHERE event_search.event_id=v.event_id",
            ),
            ..SAME
        },
        mysql: Shape {
            table: Some("event_search"),
            filter: "t.value IS NOT NULL",
            write: Some(
                "UPDATE {v} STRAIGHT_JOIN events e ON e.event_hash=UNHEX(SHA2(v.event_id,256))
                 STRAIGHT_JOIN event_search s ON s.event_pk=e.id SET s.value=v.value",
            ),
            ..BY_EVENT
        },
    },
    on_mysql(
        "event_edges",
        &[text("event_id"), text("prev_event_id")],
        BY_EVENT,
    ),
    on_mysql(
        "event_auth",
        &[text("event_id"), text("auth_event_id")],
        BY_EVENT,
    ),
    on_mysql(
        "missing_events",
        &[text("room_id"), text("event_id"), text("referenced_by")],
        Shape {
            read: &[("room_id", "r.room_id"), ("referenced_by", "e.event_id")],
            read_joins: "JOIN events e ON e.id=t.referenced_by JOIN rooms r ON r.id=t.room_pk",
            skip: &["room_id", "referenced_by"],
            add: &[("room_pk", "e.room_pk"), ("referenced_by", "e.id")],
            write_joins: "STRAIGHT_JOIN events e
                 ON e.event_hash=UNHEX(SHA2(v.referenced_by,256))",
            ..SAME
        },
    ),
    on_mysql(
        "forward_extremities",
        &[text("room_id"), text("event_id")],
        BY_ROOM_EVENT,
    ),
    on_mysql(
        "state_groups_state",
        &[
            int("state_group"),
            text("event_type"),
            text("state_key"),
            text("event_id"),
        ],
        Shape {
            read: &[("event_id", "e.event_id")],
            read_joins: "JOIN events e ON e.id=t.event_pk",
            ..BY_ROOM_EVENT
        },
    ),
    on_mysql(
        "current_state_events",
        &[
            text("room_id"),
            text("event_type"),
            text("state_key"),
            text("event_id"),
            text("membership"),
        ],
        BY_ROOM_EVENT,
    ),
    on_mysql(
        "room_memberships",
        &[
            text("room_id"),
            text("user_id"),
            text("membership"),
            text("event_id"),
            text("sender"),
            text("display_name"),
            text("avatar_url"),
            int("stream_ordering"),
            flag("forgotten"),
        ],
        BY_ROOM_EVENT,
    ),
    plain(
        "invite_state",
        &[
            text("room_id"),
            text("user_id"),
            json("state"),
            text("via"),
        ],
    ),
    Table {
        name: "sticky_events",
        columns: &[text("event_id"), int("expires_at")],
        seeded: false,
        postgres: STICKY,
        sqlite: STICKY,
        mysql: Shape {
            read: &[("event_id", "e.event_id")],
            read_joins: "JOIN events e ON e.id=t.event_pk",
            ..BY_ROOM_EVENT
        },
    },
    Table {
        name: "soft_failed_sticky",
        columns: &[text("event_id"), int("expires_at")],
        seeded: false,
        postgres: Shape {
            add: &[("room_id", "e.room_id")],
            write_joins: "JOIN events e ON e.event_id=v.event_id",
            ..SAME
        },
        sqlite: Shape {
            add: &[("room_id", "e.room_id")],
            write_joins: "JOIN events e ON e.event_id=v.event_id",
            ..SAME
        },
        mysql: Shape {
            read: &[("event_id", "e.event_id")],
            read_joins: "JOIN events e ON e.id=t.event_pk",
            ..BY_ROOM_EVENT
        },
    },
    on_mysql(
        "waiting_redactions",
        &[text("event_id"), text("redacts"), text("reach")],
        BY_EVENT,
    ),
    Table {
        name: "event_media",
        columns: &[text("media_id"), text("event_id")],
        seeded: false,
        postgres: Shape {
            filter: STORED_EVENT,
            ..SAME
        },
        sqlite: SAME,
        mysql: BY_EVENT,
    },
    plain(
        "events_awaiting_auth",
        &[
            text("event_id"),
            text("room_id"),
            text("origin"),
            int("first_ts"),
            int("next_try_ts"),
            int("tries"),
        ],
    ),
    plain(
        "held_bans",
        &[
            text("room_id"),
            text("user_id"),
            text("event_id"),
            flag("is_ban"),
            int("depth"),
            text("member_event"),
        ],
    ),
    plain(
        "receipts",
        &[
            text("room_id"),
            text("user_id"),
            text("receipt_type"),
            text("thread_id"),
            text("event_id"),
            json("data"),
            int("stream_id"),
        ],
    ),
    plain(
        "thread_subscriptions",
        &[
            text("user_id"),
            text("room_id"),
            text("thread_root"),
            flag("subscribed"),
            flag("automatic"),
            int("stream_id"),
            int("unsubscribed_at"),
        ],
    ),
    // PostgreSQL and SQLite keep the client's own transaction ID of an event in a row under
    // "event:<event ID>"; no other key starts with that.
    Table {
        name: "event_txn_ids",
        columns: &[
            text("user_id"),
            text("device_id"),
            text("txn_id"),
            text("event_id"),
            flag("is_echo"),
            int("created_ts"),
        ],
        seeded: false,
        postgres: Shape {
            read: TXN_READ,
            skip: &["txn_id", "event_id", "is_echo"],
            add: &[
                ("txn_id", "CASE WHEN v.is_echo THEN 'event:'||v.event_id ELSE v.txn_id END"),
                ("event_id", "CASE WHEN v.is_echo THEN v.txn_id ELSE v.event_id END"),
            ],
            ..SAME
        },
        sqlite: Shape {
            read: TXN_READ,
            skip: &["txn_id", "event_id", "is_echo"],
            add: &[
                ("txn_id", "CASE WHEN v.is_echo THEN 'event:'||v.event_id ELSE v.txn_id END"),
                ("event_id", "CASE WHEN v.is_echo THEN v.txn_id ELSE v.event_id END"),
            ],
            ..SAME
        },
        mysql: SAME,
    },
    plain(
        "delayed_events",
        &[
            text("delay_id"),
            text("user_id"),
            text("device_id"),
            text("room_id"),
            text("event_type"),
            text("state_key"),
            json("content"),
            int("delay_ms"),
            int("running_since"),
            text("txn_id"),
            int("created_ts"),
            int("finalised_ts"),
            text("finalised_event_id"),
            json("finalised_error"),
            text("sticky_marker"),
            int("sticky_duration_ms"),
        ],
    ),
    plain(
        "event_delay_ids",
        &[text("event_id"), text("user_id"), text("delay_id")],
    ),
    plain(
        "rtc_participants",
        &[
            text("lk_room"),
            text("lk_identity"),
            text("user_id"),
            text("device_id"),
            text("room_id"),
            int("issued_ts"),
        ],
    ),
    on_mysql(
        "rtc_delegated_leaves",
        &[
            text("delay_id"),
            text("user_id"),
            text("room_id"),
            text("lk_room"),
            text("lk_identity"),
            int("created_ts"),
            int("connected_ts"),
        ],
        Shape {
            read: &[("delay_id", "p.delay_id")],
            read_joins: "JOIN delayed_events p ON p.id=t.delay_pk",
            skip: &["delay_id"],
            add: &[("delay_pk", "p.id")],
            write_joins: "STRAIGHT_JOIN delayed_events p
                 ON p.delay_hash=UNHEX(SHA2(v.delay_id,256))",
            ..SAME
        },
    ),
    plain(
        "appservice_positions",
        &[text("appservice_id"), int("stream_ordering")],
    ),
    plain(
        "appservice_leaves",
        &[
            text("appservice_id"),
            int("stream_ordering"),
            text("event_id"),
            text("room_version"),
            // Signed: byte for byte.
            text("json"),
            int("kept_ts"),
        ],
    ),
    // Federation.
    Table {
        name: "federation_destinations",
        columns: &[
            text("destination"),
            int("failure_ts"),
            int("retry_last_ts"),
            int("retry_interval_ms"),
            int("last_successful_ts"),
            text("last_failure"),
        ],
        seeded: false,
        postgres: Shape {
            filter: KNOWN_DESTINATION,
            ..SAME
        },
        sqlite: Shape {
            filter: KNOWN_DESTINATION,
            ..SAME
        },
        mysql: Shape {
            filter: KNOWN_DESTINATION,
            ..SAME
        },
    },
    Table {
        name: "federation_outbox",
        columns: &[
            int("id"),
            text("destination"),
            text("kind"),
            text("event_id"),
            json("edu_json"),
            int("created_ts"),
        ],
        seeded: false,
        // Asaroton before #412 kept every typing and presence update for a server that does not
        // answer. The other databases hold the last one only.
        postgres: Shape {
            filter: "NOT (t.kind='edu' AND t.edu_json->>'edu_type' IN ('m.typing','m.presence')
                 AND EXISTS (SELECT 1 FROM federation_outbox n
                     WHERE n.destination=t.destination AND n.kind='edu' AND n.id>t.id
                       AND n.edu_json->>'edu_type'=t.edu_json->>'edu_type'
                       AND ((t.edu_json->>'edu_type'='m.typing'
                             AND jsonb_typeof(t.edu_json#>'{content,user_id}')='string'
                             AND jsonb_typeof(t.edu_json#>'{content,room_id}')='string'
                             AND n.edu_json#>'{content,user_id}'=t.edu_json#>'{content,user_id}'
                             AND n.edu_json#>'{content,room_id}'=t.edu_json#>'{content,room_id}')
                         OR (t.edu_json->>'edu_type'='m.presence'
                             AND jsonb_typeof(t.edu_json#>'{content,push,0,user_id}')='string'
                             AND t.edu_json#>'{content,push,1}' IS NULL
                             AND n.edu_json#>'{content,push,1}' IS NULL
                             AND n.edu_json#>'{content,push,0,user_id}'
                                 =t.edu_json#>'{content,push,0,user_id}'))))",
            ..SAME
        },
        sqlite: Shape {
            derived: Some(&derive::OUTBOX),
            add: &[("replacement_key", "v.replacement_key")],
            ..SAME
        },
        mysql: Shape {
            read: &[
                ("destination", "d.destination"),
                ("kind", "IF(t.is_edu,'edu','pdu')"),
            ],
            derived: Some(&derive::OUTBOX),
            skip: &["destination", "kind"],
            add: &[
                ("destination_pk", "d.id"),
                ("edu_type", "v.edu_type"),
                ("replacement_key", "v.replacement_key"),
            ],
            ..BY_DESTINATION
        },
    },
    on_mysql(
        "federation_delivered_rooms",
        &[
            text("destination"),
            text("room_id"),
            int("stream_ordering"),
        ],
        BY_DESTINATION,
    ),
    on_mysql(
        "federation_received_transactions",
        &[
            text("origin"),
            text("transaction_id"),
            json("response"),
            int("received_ts"),
        ],
        Shape {
            read: &[("origin", "d.destination")],
            read_joins: "JOIN federation_destinations d ON d.id=t.origin_pk",
            skip: &["origin"],
            add: &[("origin_pk", "d.id")],
            write_joins: "STRAIGHT_JOIN federation_destinations d
                 ON d.destination_hash=UNHEX(SHA2(v.origin,256))",
            before: &["INSERT INTO federation_destinations (destination)
                 SELECT DISTINCT v.origin FROM {v} LEFT JOIN federation_destinations d
                 ON d.destination_hash=UNHEX(SHA2(v.origin,256)) WHERE d.id IS NULL"],
            ..SAME
        },
    ),
    on_mysql(
        "federation_server_discovery",
        &[
            text("server_name"),
            text("host"),
            int("port"),
            text("host_header"),
            text("tls_name"),
            int("expires_ts"),
        ],
        Shape {
            read: &[("server_name", "d.destination")],
            read_joins: "JOIN federation_destinations d ON d.id=t.server_pk",
            skip: &["server_name"],
            add: &[("server_pk", "d.id")],
            write_joins: "STRAIGHT_JOIN federation_destinations d
                 ON d.destination_hash=UNHEX(SHA2(v.server_name,256))",
            before: &["INSERT INTO federation_destinations (destination)
                 SELECT DISTINCT v.server_name FROM {v} LEFT JOIN federation_destinations d
                 ON d.destination_hash=UNHEX(SHA2(v.server_name,256)) WHERE d.id IS NULL"],
            ..SAME
        },
    ),
    plain(
        "federation_received_to_device",
        &[text("origin"), text("message_id"), int("received_ts")],
    ),
    // Media.
    plain(
        "media",
        &[
            text("server_name"),
            text("media_id"),
            text("user_id"),
            text("content_type"),
            int("size"),
            text("upload_name"),
            text("sha256"),
            int("created_ts"),
            int("uploaded_ts"),
            flag("quarantined"),
            flag("protected_media"),
            text("quarantine_actor"),
            text("quarantine_room"),
            int("last_access_ts"),
        ],
    ),
    plain(
        "media_thumbnails",
        &[
            text("server_name"),
            text("media_id"),
            int("width"),
            int("height"),
            text("method"),
            text("content_type"),
            int("size"),
        ],
    ),
    // After the media: the change log is written by the server, not by triggers.
    plain(
        "media_quarantine_changes",
        &[
            int("position"),
            text("origin"),
            text("media_id"),
            flag("quarantined"),
        ],
    ),
    // Administration.
    seeded("moderation_cursor", &[int("singleton"), int("position")]),
    plain(
        "moderation_reports",
        &[
            int("id"),
            text("kind"),
            int("received_ts"),
            text("reporter"),
            text("room_id"),
            text("target_user_id"),
            text("payload"),
        ],
    ),
    plain(
        "admin_room_blocks",
        &[text("room_id"), text("operator_id")],
    ),
    plain(
        "admin_room_tasks",
        &[
            text("task_id"),
            text("room_id"),
            text("action"),
            text("status"),
            int("updated_ms"),
            text("active_room"),
            text("outcome"),
            text("failure"),
            text("task_owner"),
        ],
    ),
    plain(
        "support_requests",
        &[
            text("request_id"),
            text("account_id"),
            text("operator_id"),
            text("operator_session"),
            text("reason"),
            text("phase"),
            int("requested_ts"),
            int("expires_ts"),
            int("decided_ts"),
            int("issued_ts"),
            int("closed_ts"),
            text("closed_by"),
            text("ticket_digest"),
        ],
    ),
    plain(
        "support_reads",
        &[
            int("seq"),
            text("request_id"),
            int("read_ts"),
            text("operation"),
            text("room_id"),
        ],
    ),
    seeded("background_control", &[int("singleton"), flag("enabled")]),
    seeded(
        "background_jobs",
        &[
            text("job_name"),
            text("phase"),
            int("requested_ts"),
            int("cursor_pos"),
            int("end_pos"),
            int("item_count"),
            int("elapsed_ms"),
            int("mismatches"),
            text("failure"),
            int("repaired"),
        ],
    ),
    seeded("event_resign_plan", &[int("singleton"), text("selection")]),
];

const STICKY: Shape = Shape {
    add: &[
        ("room_id", "e.room_id"),
        ("sender", "e.sender"),
        ("stream_ordering", "e.stream_ordering"),
    ],
    write_joins: "JOIN events e ON e.event_id=v.event_id",
    ..SAME
};
const BY_DESTINATION: Shape = Shape {
    read: &[("destination", "d.destination")],
    read_joins: "JOIN federation_destinations d ON d.id=t.destination_pk",
    skip: &["destination"],
    add: &[("destination_pk", "d.id")],
    write_joins: "STRAIGHT_JOIN federation_destinations d
         ON d.destination_hash=UNHEX(SHA2(v.destination,256))",
    before: &["INSERT INTO federation_destinations (destination)
         SELECT DISTINCT v.destination FROM {v} LEFT JOIN federation_destinations d
         ON d.destination_hash=UNHEX(SHA2(v.destination,256)) WHERE d.id IS NULL"],
    ..SAME
};
const TXN_READ: &[(&str, &str)] = &[
    (
        "txn_id",
        "CASE WHEN substr(t.txn_id,1,6)='event:' THEN t.event_id ELSE t.txn_id END",
    ),
    (
        "event_id",
        "CASE WHEN substr(t.txn_id,1,6)='event:' THEN substr(t.txn_id,7) ELSE t.event_id END",
    ),
    ("is_echo", "substr(t.txn_id,1,6)='event:'"),
];

/// What `MySQL` insists on and the other two do not check: `(table, column, parent, key, room)`.
/// A row that refers to something that is not there, or that belongs to another room than `room`,
/// cannot be written, so it is looked for beforehand.
pub(super) const REFERENCES: &[(&str, &str, &str, &str, Option<&str>)] = &[
    ("state_groups", "room_id", "rooms", "room_id", None),
    ("state_groups", "prev_group", "state_groups", "id", OWN_ROOM),
    ("events", "room_id", "rooms", "room_id", None),
    ("events", "state_group", "state_groups", "id", OWN_ROOM),
    ("event_edges", "event_id", "events", "event_id", None),
    ("event_auth", "event_id", "events", "event_id", None),
    (
        "missing_events",
        "referenced_by",
        "events",
        "event_id",
        OWN_ROOM,
    ),
    (
        "forward_extremities",
        "event_id",
        "events",
        "event_id",
        OWN_ROOM,
    ),
    (
        "state_groups_state",
        "event_id",
        "events",
        "event_id",
        Some("(SELECT g.room_id FROM state_groups g WHERE g.id=t.state_group)"),
    ),
    (
        "current_state_events",
        "event_id",
        "events",
        "event_id",
        OWN_ROOM,
    ),
    (
        "room_memberships",
        "event_id",
        "events",
        "event_id",
        OWN_ROOM,
    ),
    ("sticky_events", "event_id", "events", "event_id", None),
    ("soft_failed_sticky", "event_id", "events", "event_id", None),
    ("waiting_redactions", "event_id", "events", "event_id", None),
];

const OWN_ROOM: Option<&str> = Some("t.room_id");

/// Columns and tables that are not carried over, with the reason. Checked against the schemas by
/// the tests, together with [`TABLES`].
#[cfg(all(test, feature = "sqlite", feature = "mysql"))]
pub(super) const LEFT_OUT: &[(&str, &str)] = &[
    // Never read.
    ("access_tokens", "last_used_ts"),
    ("pushers", "last_stream_ordering"),
    ("rooms", "has_auth_chain_index"),
    // Derived from the events.
    ("event_relations", "*"),
    ("event_search", "*"),
    ("event_search_terms", "*"),
    ("event_search_fts", "*"),
    ("event_search_fts_config", "*"),
    ("event_search_fts_data", "*"),
    ("event_search_fts_docsize", "*"),
    ("event_search_fts_idx", "*"),
    ("search_index_merge", "*"),
    ("sticky_events", "room_id"),
    ("sticky_events", "sender"),
    ("sticky_events", "stream_ordering"),
    ("soft_failed_sticky", "room_id"),
    // Derived from the row.
    ("federation_outbox", "replacement_key"),
    ("federation_outbox", "edu_type"),
    // Written together with the rows that refer to them.
    ("one_time_key_scopes", "*"),
    ("key_backup_users", "*"),
    ("registration_email_signups", "*"),
    // Empty: `check_source` refuses a source in which it is not.
    ("deleted_rooms", "*"),
    // The counters.
    ("event_stream_positions", "*"),
    ("sync_stream_positions", "*"),
    ("event_backfill_position", "*"),
    ("device_list_reservations", "*"),
    ("sqlite_sequence", "*"),
    // Rows to lock on, and the migrations' own.
    ("asaroton_signing_lock", "*"),
    ("email_address_locks", "*"),
    ("filter_locks", "*"),
    ("asaroton_mysql_migrations", "*"),
    ("_sqlx_migrations", "*"),
];
