#!/usr/bin/env python3
"""Compare a Synapse database with the Asaroton database imported from it.

Compares accounts by Matrix ID and checks records for the selected rooms and active users.
Usage: compare-synapse.py SYNAPSE_DSN ASAROTON_DSN   (libpq connection strings or URLs)
"""
import csv
import io
import json
import os
import subprocess
import sys
import tempfile
from bisect import insort
from collections import Counter
from contextlib import closing
from decimal import Decimal
from heapq import merge
from itertools import groupby
from operator import itemgetter

# Selection arrays for a large migration can exceed the csv module's default field limit.
csv.field_size_limit(sys.maxsize)
PSQL = ["psql", "-Xt", "--csv", "-v", "ON_ERROR_STOP=1"]
PG_ENV = {**os.environ, "PGCLIENTENCODING": "UTF8"}

def q(dsn, sql):
    result = subprocess.run(
        [*PSQL, "-d", dsn],
        input=(sql + ";\n").encode("utf-8"), stdout=subprocess.PIPE,
        env=PG_ENV,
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

def compare(label, syn_sql, tes_sql):
    global problems
    a = {r[0]: r[1:] for r in q(syn, syn_sql)}
    b = {r[0]: r[1:] for r in q(tes, tes_sql)}
    diff = [k for k in sorted(a.keys() | b.keys()) if k not in a or k not in b or a[k] != b[k]]
    print(f"{label}: {len(a)} synapse, {len(b)} asaroton, {len(diff)} differences")
    for k in diff[:15]:
        label_key = k if k.isprintable() else repr(k)
        print(f"   {label_key}: synapse={a.get(k)} asaroton={b.get(k)}")
    problems += len(diff)

def json_number(value):
    # Decimal compares numbers exactly. The tuple keeps 1 distinct from JSON true.
    return (Decimal(value),)

def parse_definition(text, kind, label):
    try:
        return json.loads(text, parse_int=json_number, parse_float=json_number)
    except ValueError:
        sys.exit(f"Invalid JSON for {kind} {label!r}")

def saved_filter(row):
    user, filter_id, definition = row
    label = f"{user} filter {filter_id}"
    return (user, int(filter_id)), label, parse_definition(definition, "saved filter", label)

def account_profile(row):
    user, definition = row
    return user, user, parse_definition(definition, "profile", user)

def state_group(row):
    group_id, room, parent = row
    return int(group_id), f"state group {group_id}", (room, parent)

def ordered_rows(side, dsn, sql, parse):
    # FETCH_COUNT bounds libpq's result buffer. A large account list can exceed the
    # command-line size limit, so pass the query on stdin.
    with tempfile.TemporaryFile() as query:
        query.write((sql + ";\n").encode("utf-8"))
        query.seek(0)
        with subprocess.Popen([*PSQL, "-v", "FETCH_COUNT=64", "-d", dsn], stdin=query,
                              stdout=subprocess.PIPE, env=PG_ENV) as proc:
            try:
                with io.TextIOWrapper(proc.stdout, encoding="utf-8", newline="") as output:
                    for row in csv.reader(output):
                        key, label, value = parse(row)
                        yield key, side, label, value
            except BaseException:
                proc.kill()
                raise
            if status := proc.wait():
                sys.exit(status)

def compared_rows(source_sql, target_sql, parse):
    by_id = itemgetter(0)
    with closing(ordered_rows("synapse", syn, source_sql, parse)) as source, \
         closing(ordered_rows("asaroton", tes, target_sql, parse)) as target:
        for _, rows in groupby(merge(source, target, key=by_id), key=by_id):
            values = {}
            for _, side, label, value in rows:
                values[side] = value
            if "synapse" not in values:
                result = "extra"
            elif "asaroton" not in values:
                result = "missing"
            elif values["synapse"] != values["asaroton"]:
                result = "changed"
            else:
                result = "equal"
            yield label, result

def compare_records(title, source_sql, target_sql, parse, changed):
    source_count = target_count = differences = 0
    examples = []
    details = {"extra": "only in asaroton", "missing": "missing in asaroton", "changed": changed}
    with closing(compared_rows(source_sql, target_sql, parse)) as records:
        for label, result in records:
            source_count += result != "extra"
            target_count += result != "missing"
            if result == "equal":
                continue
            differences += 1
            # Keep the first 15 display labels in the original report's lexical order.
            if len(examples) < 15 or label < examples[-1][0]:
                insort(examples, (label, details[result]))
                del examples[15:]
    print(f"{title}: {source_count} synapse, {target_count} asaroton, {differences} differences")
    for label, detail in examples:
        print(f"   {label if label.isprintable() else repr(label)}: {detail}")
    return differences

def compare_saved_filters():
    source_sql = f"""SELECT full_user_id, filter_id, convert_from(filter_json, 'UTF8') FROM user_filters
                     WHERE full_user_id = ANY({users_arr}) ORDER BY full_user_id COLLATE "C", filter_id"""
    target_sql = f"""SELECT user_id, filter_id, filter_json FROM filters
                     WHERE user_id = ANY({users_arr}) ORDER BY user_id COLLATE "C", filter_id"""
    return compare_records("saved filters for active users", source_sql, target_sql,
                           saved_filter, "filter definition differs")

def compare_profiles():
    # Build one JSON value so SQL NULL remains distinct from an empty name or avatar.
    # Older Synapse schemas lack fields, and the importer clears deactivated profiles.
    source_sql = """SELECT u.name, jsonb_build_array(
                        CASE WHEN u.deactivated = 0 THEN p.displayname END,
                        CASE WHEN u.deactivated = 0 THEN p.avatar_url END,
                        CASE WHEN u.deactivated = 0 AND jsonb_typeof(to_jsonb(p)->'fields') = 'object'
                             THEN to_jsonb(p)->'fields' ELSE '{}'::jsonb END)
                    FROM users u LEFT JOIN profiles p ON p.full_user_id = u.name
                    ORDER BY u.name COLLATE "C" """
    target_sql = """SELECT user_id, jsonb_build_array(display_name, avatar_url, profile_fields)
                    FROM users ORDER BY user_id COLLATE "C" """
    return compare_records("profiles per account", source_sql, target_sql,
                           account_profile, "profile differs")

def compare_state_groups():
    # The importer retains a parent only if its ID belongs to a selected group.
    source_sql = f"""SELECT g.id, g.room_id, parent.id
                     FROM (SELECT {arr} AS rooms) selection
                     CROSS JOIN state_groups g
                     LEFT JOIN state_group_edges e ON e.state_group = g.id
                     LEFT JOIN state_groups parent ON parent.id = e.prev_state_group
                                                  AND parent.room_id = ANY(selection.rooms)
                     WHERE g.room_id = ANY(selection.rooms) ORDER BY g.id"""
    target_sql = f"""SELECT id, room_id, prev_group FROM state_groups
                     WHERE room_id = ANY({arr}) ORDER BY id"""
    return compare_records("state group identities and parents", source_sql, target_sql,
                           state_group, "room or parent differs")

def current_state(row):
    room, event_type, state_key, event, membership_is_null, membership = row
    return (room, event_type, state_key), room, (event, membership_is_null, membership)

def compare_current_state():
    # CSV decodes SQL NULL and the empty string alike, so include nullness explicitly.
    sql = '''SELECT room_id, {event_type}, state_key, event_id, membership IS NULL, membership
             FROM current_state_events WHERE room_id = ANY({rooms})
             ORDER BY room_id COLLATE "C", {event_type} COLLATE "C", state_key COLLATE "C"'''
    source_sql = sql.format(event_type="type", rooms=arr)
    target_sql = sql.format(event_type="event_type", rooms=arr)
    source_rooms = target_rooms = differences = 0
    examples = []
    with closing(compared_rows(source_sql, target_sql, current_state)) as records:
        for room, entries in groupby(records, key=itemgetter(0)):
            counts = Counter(result for _, result in entries)
            source_rooms += any(result != "extra" for result in counts)
            target_rooms += any(result != "missing" for result in counts)
            missing, extra, changed = counts["missing"], counts["extra"], counts["changed"]
            if missing or extra or changed:
                differences += 1
                if len(examples) < 15:
                    examples.append((room, missing, extra, changed))
    print(f"current state rows per room: {source_rooms} synapse, {target_rooms} asaroton, {differences} differences")
    for room, missing, extra, changed in examples:
        print(f"   {room if room.isprintable() else repr(room)}: {missing} missing, {extra} extra, {changed} changed")
    return differences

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
problems += compare_current_state()
compare("joined members per room",
        f"SELECT room_id, count(*) FROM current_state_events WHERE room_id = ANY({arr}) AND type = 'm.room.member' AND membership = 'join' GROUP BY 1",
        f"SELECT room_id, count(*) FROM current_state_events WHERE room_id = ANY({arr}) AND event_type = 'm.room.member' AND membership = 'join' GROUP BY 1")
compare("forward extremities per room",
        f"SELECT room_id, string_agg(event_id, ',' ORDER BY event_id COLLATE \"C\") FROM event_forward_extremities WHERE room_id = ANY({arr}) GROUP BY 1",
        f"SELECT room_id, string_agg(event_id, ',' ORDER BY event_id COLLATE \"C\") FROM forward_extremities WHERE room_id = ANY({arr}) GROUP BY 1")
compare("latest event per room",
        f"SELECT room_id, max(stream_ordering) FROM events WHERE room_id = ANY({arr}) GROUP BY 1",
        f"SELECT room_id, max(stream_ordering) FROM events WHERE room_id = ANY({arr}) GROUP BY 1")
compare("state groups per room",
        f"SELECT room_id, count(*) FROM state_groups WHERE room_id = ANY({arr}) GROUP BY 1",
        f"SELECT room_id, count(*) FROM state_groups WHERE room_id = ANY({arr}) GROUP BY 1")
problems += compare_state_groups()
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
problems += compare_saved_filters()
problems += compare_profiles()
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
