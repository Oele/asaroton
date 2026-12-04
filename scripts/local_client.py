"""Access the homeserver's own listener from a local administration script."""

import http.client
import ssl
import urllib.parse
import urllib.request


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def local_client(config):
    """Return a base URL and opener. Admin requests stay on the configured listener."""
    listener = config.get("listeners", {}).get("client", {})
    address = urllib.parse.urlsplit("//" + listener.get("bind", "127.0.0.1:8008"))
    host = {"0.0.0.0": "127.0.0.1", "::": "::1"}.get(address.hostname, address.hostname)
    authority = f"[{host}]:{address.port}" if ":" in host else f"{host}:{address.port}"
    handlers = [urllib.request.ProxyHandler({}), NoRedirect()]
    if not (listener.get("acme") or listener.get("tls_cert")):
        return "http://" + authority, urllib.request.build_opener(*handlers)

    public = config.get("public_base_url") or "https://" + config["server_name"]
    domains = config.get("acme", {}).get("domains", []) if listener.get("acme") else []
    name = domains[0] if domains else urllib.parse.urlsplit(public).hostname
    trust = ssl.create_default_context()

    class LocalTLSConnection(http.client.HTTPConnection):
        def connect(self):
            super().connect()
            try:
                self.sock = trust.wrap_socket(self.sock, server_hostname=name)
            except ssl.SSLCertVerificationError as error:
                # A file-based installation may already use a certificate for the bind IP.
                if listener.get("acme") or name == host or error.verify_code not in (62, 64):
                    raise
                super().connect()
                self.sock = trust.wrap_socket(self.sock, server_hostname=host)

    class LocalTLSHandler(urllib.request.HTTPSHandler):
        def https_open(self, request):
            return self.do_open(LocalTLSConnection, request)

    handlers.append(LocalTLSHandler())
    return "https://" + authority, urllib.request.build_opener(*handlers)
