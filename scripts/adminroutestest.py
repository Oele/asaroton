#!/usr/bin/env python3
"""Check every documented operator method on a disposable homeserver without admin privileges."""
import argparse
import re
import tempfile
from pathlib import Path
from urllib.parse import quote

from adminexperimentaltest import serve
from storage_upgrade_backends import storage_fixture


CATALOGUE = Path(__file__).resolve().parents[1] / 'docs/admin-api.md'


def routes():
    seen = set()
    for row in CATALOGUE.read_text().splitlines():
        match = re.match(r'^\| ((?:GET|POST|PUT|DELETE)(?:, (?:GET|POST|PUT|DELETE))*) \| ([^|]+) \|', row)
        if not match:
            continue
        for path in re.findall(r'`([^`]+)`', match[2]):
            versioned = path if path.startswith(('v2/', 'v3/')) else 'v1/' + path
            for verb in match[1].split(', '):
                route = verb, '/_synapse/admin/' + versioned
                if route in seen:
                    raise AssertionError(f'Duplicate operator method in the catalogue: {route}')
                seen.add(route)
    assert len(seen) == 107, 'Update this check when the supported operator catalogue changes'
    for version in ('api/v1', 'r0', 'v3', 'unstable'):
        seen.add(('GET', '/_matrix/client/' + version + '/admin/whois/{user}'))
    return sorted(seen)


def check(server):
    other, _ = server.register('target')
    reader, ordinary = server.register('reader')
    status, profile = server.req('GET', '/_matrix/client/v3/account/whoami', token=ordinary)
    assert status == 200 and profile['user_id'] == reader
    values = {'user': other, 'room': '!target:' + server.name, 'roomOrAlias': '!target:' + server.name,
              'event': '$event', 'server': server.name}
    for verb, pattern in routes():
        path = re.sub(r'\{([^}]+)\}', lambda m: quote(values.get(m[1], 'example'), safe=''), pattern)
        if path.endswith('/timestamp_to_event'):
            path += '?ts=1&dir=b'
        data = {} if verb != 'GET' else None
        if path.endswith('/v1/server_version'):
            status, response = server.req(verb, path)
            assert status == 200 and response.get('server_version'), (pattern, status)
            continue
        if path.endswith('/v1/register'):
            if verb == 'GET':
                status, response = server.req(verb, path)
                assert status == 200 and response.get('nonce'), (pattern, status)
            else:
                # Registration authenticates the request with its own shared secret.
                data = {'nonce': 'unissued', 'username': 'inactive', 'password': 'fixture', 'mac': 'invalid'}
                assert server.req(verb, path, data)[0] in (400, 403)
            continue
        for token in (None, ordinary):
            status, response = server.req(verb, path, data, token)
            # Standalone mode has no external identity-provider callback.
            if path.endswith('/_allow_cross_signing_replacement_without_uia') and status == 404:
                continue
            expected = 401 if token is None else 403
            assert status == expected, (verb, pattern, bool(token), status, response)
    print('Verified registration authentication and access control for all 107 operator routes and four whois aliases.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('binary', type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='asaroton-admin-routes-') as name:
        work = Path(name)
        with storage_fixture('sqlite', work) as storage, serve(work / 'server', storage.source_url, args.binary.resolve()) as hs:
            check(hs)
