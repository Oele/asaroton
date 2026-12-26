"""The rows of a MySQL lab database in the shape that PostgreSQL and SQLite keep them.

MySQL refers to users, rooms, events, devices and servers by an internal number, so SQL that a
lab script writes for `room_id` or `event_id` does not fit its tables. Next to each database this
makes one with a view per table, under the table's own name, that shows the Matrix IDs again.
Scripts read there, and write to tables that are the same on every backend. A joined row can be
updated in the columns of the table itself, but not deleted or inserted; the columns that come
from another table refuse an update, which would change that table (`base` in scripts/fedlab.py
names a table itself).
"""

USER = "JOIN {db}.users u ON u.id = t.user_pk"
ROOM = "JOIN {db}.rooms r ON r.id = t.room_pk"
EVENT = "JOIN {db}.events e ON e.id = t.event_pk"
EVENT_ROOM = EVENT + " JOIN {db}.rooms r ON r.id = e.room_pk"
SERVER = "JOIN {db}.federation_destinations d ON d.id = t."
KEY_SCOPE = "JOIN {db}.one_time_key_scopes s ON s.scope_id = t.scope_id"
DEVICE = "JOIN {db}.devices v ON v.id = t.device_pk JOIN {db}.users u ON u.id = v.user_pk"

# Per table: what it is joined with, and the columns that this adds (SQL by name).
JOINED = {
    "access_tokens": (USER, {"user_id": "u.user_id"}),
    "account_email_proofs": (USER, {"user_id": "u.user_id"}),
    "account_renewals": (USER, {"user_id": "u.user_id"}),
    "admin_account_types": (USER, {"user_id": "u.user_id"}),
    "admin_account_validity": (USER, {"user_id": "u.user_id"}),
    "admin_shadow_bans": (USER, {"user_id": "u.user_id"}),
    "current_state_events": (ROOM + " " + EVENT, {"room_id": "r.room_id", "event_id": "e.event_id"}),
    "dehydrated_devices": (DEVICE, {"user_id": "u.user_id", "device_id": "v.device_id"}),
    "devices": (USER, {"user_id": "u.user_id"}),
    "event_auth": (EVENT, {"event_id": "e.event_id"}),
    "event_edges": (EVENT, {"event_id": "e.event_id"}),
    "event_media": (EVENT, {"event_id": "e.event_id"}),
    "event_relations": (EVENT_ROOM, {
        "event_id": "e.event_id", "room_id": "r.room_id", "relates_to": "t.target_id",
        "rel_type": "t.relation_type", "event_type": "e.event_type", "sender": "e.sender",
        "origin_server_ts": "e.origin_server_ts", "stream_ordering": "e.stream_ordering"}),
    "event_search": (EVENT_ROOM, {
        "event_id": "e.event_id", "room_id": "r.room_id", "stream_ordering": "e.stream_ordering",
        "origin_server_ts": "e.origin_server_ts"}),
    # The others keep the transaction ID of an event under the ID "event:$event".
    "event_txn_ids": ("", {
        "txn_id": "IF(t.is_echo, CONCAT('event:', t.event_id), t.txn_id)",
        "event_id": "IF(t.is_echo, t.txn_id, t.event_id)"}),
    "events": (ROOM, {"room_id": "r.room_id"}),
    "external_oidc_identities": (USER, {"user_id": "u.user_id"}),
    "fallback_keys": (KEY_SCOPE, {
        "user_id": "s.user_id", "device_id": "s.device_id", "algorithm": "s.algorithm"}),
    "federation_delivered_rooms": (SERVER + "destination_pk", {"destination": "d.destination"}),
    "federation_outbox": (SERVER + "destination_pk", {
        "destination": "d.destination", "kind": "IF(t.is_edu, 'edu', 'pdu')"}),
    "federation_received_transactions": (SERVER + "origin_pk", {"origin": "d.destination"}),
    "federation_server_discovery": (SERVER + "server_pk", {"server_name": "d.destination"}),
    "forward_extremities": (ROOM + " " + EVENT, {"room_id": "r.room_id", "event_id": "e.event_id"}),
    "key_backup_keys": (
        "JOIN {db}.key_backup_versions b ON b.id = t.version_pk JOIN {db}.key_backup_users u ON u.id = b.user_pk",
        {"user_id": "u.user_id", "version": "b.version"}),
    "key_backup_versions": ("JOIN {db}.key_backup_users u ON u.id = t.user_pk", {"user_id": "u.user_id"}),
    "missing_events": (ROOM + " JOIN {db}.events e ON e.id = t.referenced_by", {
        "room_id": "r.room_id", "referenced_by": "e.event_id"}),
    "one_time_keys": (KEY_SCOPE, {
        "user_id": "s.user_id", "device_id": "s.device_id", "algorithm": "s.algorithm"}),
    "refresh_tokens": (USER, {"user_id": "u.user_id"}),
    "registration_terms_acceptances": (USER, {"user_id": "u.user_id"}),
    "room_memberships": (ROOM + " " + EVENT, {"room_id": "r.room_id", "event_id": "e.event_id"}),
    "rtc_delegated_leaves": ("JOIN {db}.delayed_events y ON y.id = t.delay_pk", {"delay_id": "y.delay_id"}),
    "soft_failed_sticky": (EVENT_ROOM, {"event_id": "e.event_id", "room_id": "r.room_id"}),
    "state_groups": (ROOM, {"room_id": "r.room_id"}),
    "state_groups_state": (EVENT, {"event_id": "e.event_id"}),
    "sticky_events": (EVENT_ROOM, {
        "event_id": "e.event_id", "room_id": "r.room_id", "sender": "e.sender",
        "stream_ordering": "e.stream_ordering"}),
    "to_device_messages": (DEVICE, {"user_id": "u.user_id", "device_id": "v.device_id"}),
    "user_threepids": (USER, {"user_id": "u.user_id"}),
    "waiting_redactions": (EVENT, {"event_id": "e.event_id"}),
    "users": ("LEFT JOIN {db}.registration_email_signups g ON g.user_pk = t.id",
              {"email_signup": "g.user_pk IS NOT NULL"}),
}
# Internal keys that a view leaves out, with every generated column.
INTERNAL = {"user_pk", "room_pk", "event_pk", "device_pk", "destination_pk", "origin_pk", "server_pk",
            "scope_id", "version_pk", "delay_pk"}


def rows_database(name):
    return name + "_rows"


def views(name, columns):
    """The SQL that makes the views for database `name`. `columns` are rows of table, column
    and whether the column is generated."""
    tables = {}
    for table, column, generated in columns:
        own = tables.setdefault(table, [])
        if not generated and column not in INTERNAL:
            own.append(column)
    target = rows_database(name)
    statements = [f"DROP DATABASE IF EXISTS `{target}`", f"CREATE DATABASE `{target}`"]
    for table, own in tables.items():
        join, added = JOINED.get(table, ("", {}))
        if not own and not added:
            continue
        shown = [f"t.`{column}`" for column in own if column not in added]
        # An expression, so that an update of it fails instead of renaming a user or an event.
        shown += [f"COALESCE({sql}) AS `{column}`" for column, sql in added.items()]
        statements.append(f"CREATE VIEW `{target}`.`{table}` AS SELECT {', '.join(shown)}"
                          f" FROM `{name}`.`{table}` t {join.format(db='`' + name + '`')}")
    return ";\n".join(statements) + ";\n"
