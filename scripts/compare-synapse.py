#!/usr/bin/env python3
"""Compare a Synapse database with the asaroton database imported from it.

Compares accounts by Matrix ID and checks records for the selected rooms and active users.
Usage: compare-synapse.py SYNAPSE_DSN ASAROTON_DSN   (libpq connection strings or URLs)
"""
import csv
import io
import json
import os
import subprocess
import sys
from decimal import Decimal

# Selection arrays for a large migration can exceed the csv module's default field limit.
csv.field_size_limit(sys.maxsize)

def q(dsn, sql):
    result = subprocess.run(
        ["psql", "-Xt", "--csv", "-v", "ON_ERROR_STOP=1", "-d", dsn],
        input=(sql + ";\n").encode("utf-8"), stdout=subprocess.PIPE,
        env={**os.environ, "PGCLIENTENCODING": "UTF8"},
    )
    if result.returncode:
        sys.exit(result.returncode)
    return csv.reader(io.StringIO(result.stdout.decode("utf-8"), newline=""))

def selection_array(dsn, query):
    # PostgreSQL quotes the whole array so it can also be used on the other database.
    literal = next(q(dsn, f"SELECT quote_literal(ARRAY({query})::text)"))[0]
    return literal + "::text[]"

syn, tes = sys.argv[1], sys.argv[2]
users_arr = selection_array(syn, "SELECT name FROM users WHERE deactivated = 0 ORDER BY 1")
arr = selection_array(syn, """
    SELECT DISTINCT room_id FROM local_current_membership
    WHERE user_id IN (SELECT name FROM users WHERE deactivated = 0)
      AND room_id NOT IN (SELECT room_id FROM partial_state_rooms)
    ORDER BY 1
""")
problems = 0

def compare(label, syn_sql, tes_sql, *, unpack=lambda r: (r[0], r[1:]), changed_message=None):
    global problems
    a = dict(map(unpack, q(syn, syn_sql)))
    b = dict(map(unpack, q(tes, tes_sql)))
    diff = [k for k in sorted(a.keys() | b.keys()) if k not in a or k not in b or a[k] != b[k]]
    print(f"{label}: {len(a)} synapse, {len(b)} asaroton, {len(diff)} differences")
    for k in diff[:15]:
        label_key = k if k.isprintable() else repr(k)
        if changed_message is None:
            detail = f"synapse={a.get(k)} asaroton={b.get(k)}"
        elif k not in a:
            detail = "only in asaroton"
        elif k not in b:
            detail = "missing in asaroton"
        else:
            detail = changed_message
        print(f"   {label_key}: {detail}")
    problems += len(diff)

def json_number(value):
    # Decimal compares numbers exactly. The tuple keeps 1 distinct from JSON true.
    return (Decimal(value),)

def saved_filter(row):
    user_id, filter_id, definition = row
    key = f"{user_id} filter {filter_id}"
    try:
        value = json.loads(definition, parse_int=json_number, parse_float=json_number)
    except ValueError:
        sys.exit(f"Invalid JSON for saved filter {key!r}")
    return key, value

listing = "CASE WHEN is_public THEN 'listed' ELSE 'unlisted' END"
compare("version and directory listing per room",
        f"SELECT room_id, COALESCE(room_version, '1'), {listing} FROM rooms WHERE room_id = ANY({arr})",
        f"SELECT room_id, room_version, {listing} FROM rooms WHERE room_id = ANY({arr})")
compare("room alias destinations",
        f"SELECT room_alias, room_id FROM room_aliases WHERE room_id = ANY({arr})",
        f"SELECT alias, room_id FROM room_aliases WHERE room_id = ANY({arr})")
compare("events per room",
        f"SELECT room_id, count(*) FROM events WHERE room_id = ANY({arr}) GROUP BY 1",
        f"SELECT room_id, count(*) FROM events WHERE room_id = ANY({arr}) GROUP BY 1")
compare("current state rows per room",
        f"SELECT room_id, count(*) FROM current_state_events WHERE room_id = ANY({arr}) GROUP BY 1",
        f"SELECT room_id, count(*) FROM current_state_events WHERE room_id = ANY({arr}) GROUP BY 1")
compare("joined members per room",
        f"SELECT room_id, count(*) FROM current_state_events WHERE room_id = ANY({arr}) AND type = 'm.room.member' AND membership = 'join' GROUP BY 1",
        f"SELECT room_id, count(*) FROM current_state_events WHERE room_id = ANY({arr}) AND event_type = 'm.room.member' AND membership = 'join' GROUP BY 1")
compare("forward extremities per room",
        f"SELECT room_id, string_agg(event_id, ',' ORDER BY event_id) FROM event_forward_extremities WHERE room_id = ANY({arr}) GROUP BY 1",
        f"SELECT room_id, string_agg(event_id, ',' ORDER BY event_id) FROM forward_extremities WHERE room_id = ANY({arr}) GROUP BY 1")
compare("latest event per room",
        f"SELECT room_id, max(stream_ordering) FROM events WHERE room_id = ANY({arr}) GROUP BY 1",
        f"SELECT room_id, max(stream_ordering) FROM events WHERE room_id = ANY({arr}) GROUP BY 1")
compare("state groups per room",
        f"SELECT room_id, count(*) FROM state_groups WHERE room_id = ANY({arr}) GROUP BY 1",
        f"SELECT room_id, count(*) FROM state_groups WHERE room_id = ANY({arr}) GROUP BY 1")
compare("devices per active user",
        f"SELECT user_id, count(*) FROM devices WHERE user_id = ANY({users_arr}) GROUP BY 1",
        f"SELECT user_id, count(*) FROM devices WHERE user_id = ANY({users_arr}) GROUP BY 1")
compare("access tokens per active user",
        f"SELECT user_id, count(*) FROM access_tokens WHERE user_id = ANY({users_arr}) GROUP BY 1",
        f"SELECT user_id, count(*) FROM access_tokens WHERE user_id = ANY({users_arr}) GROUP BY 1")
compare("device keys per active user",
        f"SELECT user_id, count(*) FROM e2e_device_keys_json WHERE user_id = ANY({users_arr}) GROUP BY 1",
        f"SELECT user_id, count(*) FROM device_keys WHERE user_id = ANY({users_arr}) GROUP BY 1")
compare("backup keys per active user",
        f"SELECT user_id, count(*) FROM e2e_room_keys WHERE user_id = ANY({users_arr}) GROUP BY 1",
        f"SELECT user_id, count(*) FROM key_backup_keys WHERE user_id = ANY({users_arr}) GROUP BY 1")
compare("global account data per active user",
        f"SELECT user_id, count(*) FROM account_data WHERE user_id = ANY({users_arr}) GROUP BY 1",
        f"SELECT user_id, count(*) FROM account_data WHERE user_id = ANY({users_arr}) AND room_id = '' GROUP BY 1")
compare("saved filters for active users",
        f"""SELECT full_user_id, filter_id, convert_from(filter_json, 'UTF8') FROM user_filters
            WHERE full_user_id = ANY({users_arr})""",
        f"SELECT user_id, filter_id, filter_json FROM filters WHERE user_id = ANY({users_arr})",
        unpack=saved_filter, changed_message="filter definition differs")
compare("pending and completed media per active user",
        f"""SELECT user_id, count(*) FILTER (WHERE media_length IS NULL), count(media_length)
            FROM local_media_repository WHERE user_id = ANY({users_arr}) GROUP BY user_id""",
        f"""SELECT user_id, count(*) FILTER (WHERE uploaded_ts IS NULL), count(uploaded_ts)
            FROM media WHERE user_id = ANY({users_arr}) GROUP BY user_id""")
compare("pushers per active user",
        f"SELECT user_name, count(*) FROM pushers WHERE user_name = ANY({users_arr}) AND COALESCE(enabled, true) GROUP BY 1",
        f"SELECT user_id, count(*) FROM pushers WHERE user_id = ANY({users_arr}) GROUP BY 1")
compare("deactivation, admin and guest status per account",
        """SELECT name,
                  CASE deactivated WHEN 0 THEN 'active' WHEN 1 THEN 'deactivated' ELSE 'unknown' END,
                  CASE WHEN admin <> 0 THEN 'admin' ELSE 'non-admin' END,
                  CASE WHEN is_guest <> 0 THEN 'guest' ELSE 'non-guest' END
           FROM users""",
        """SELECT user_id,
                  CASE WHEN is_deactivated THEN 'deactivated' ELSE 'active' END,
                  CASE WHEN is_admin THEN 'admin' ELSE 'non-admin' END,
                  CASE WHEN is_guest THEN 'guest' ELSE 'non-guest' END
           FROM users""")
print("OK" if problems == 0 else f"{problems} differences")
sys.exit(1 if problems else 0)
