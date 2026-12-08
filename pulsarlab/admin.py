"""Minimal Pulsar admin REST client (stdlib only)."""

import http.client
import json
import os
import urllib.error
import urllib.request

from .logic import loads_strict

PULSAR_ADMIN_URL = os.environ.get("PULSAR_ADMIN_URL", "http://localhost:8080")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None  # urllib then raises the 3xx as an HTTPError: its status is the answer


# Never follows a redirect: a redirected admin call reaches a broker the lab did not choose (a
# redirect to a topic's owner can make a lookup assign it). Its 3xx status is reported as is.
NO_REDIRECT = urllib.request.build_opener(_NoRedirect)


class Admin:
    def __init__(self, base: str = PULSAR_ADMIN_URL):
        self.base = base.rstrip("/")

    def call(self, method: str, path: str, body=None, ok=(200, 204), accepted=None, reply: dict | None = None):
        """One admin request; its decoded reply. accepted: called once the status says Pulsar
        accepted the request (in ok), before the reply is decoded, so a caller knows the request
        was accepted even if its reply then turns out unreadable (contract C29). Acceptance is the
        API's answer, not an observation of what followed. reply: a dict the HTTP status is put in
        ("status"), so a caller can say exactly what the API answered. Both happen as soon as the
        response's status line and headers are in, before its body is read (contract C46): a body
        that then fails to arrive (http.client.IncompleteRead, a reset connection) raises with the
        status already known, so the caller still reports the API's answer."""
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(f"{self.base}/admin/v2/{path.lstrip('/')}", data=data, method=method)
        req.add_header("Content-Type", "application/json")

        def answered(status):  # contract C46: the status and acceptance are known once headers are in
            if reply is not None:
                reply["status"] = status
            if status in ok and accepted is not None:
                accepted()
        try:
            resp = NO_REDIRECT.open(req, timeout=30)  # failing here: no answer (status unknown)
        except urllib.error.HTTPError as e:
            answered(e.code)
            try:
                raw = e.read()
            except (OSError, http.client.HTTPException) as bad:  # the status stands; its body is lost
                raise RuntimeError(f"{method} {path} -> {e.code}; its body could not be read: "
                                   f"{type(bad).__name__}: {bad}"[:300]) from None
            if e.code not in ok:
                raise RuntimeError(f"{method} {path} -> {e.code}: {raw[:300]!r}") from None
            status = e.code
        else:
            with resp:
                status = resp.status
                answered(status)
                # a body that fails after the headers (IncompleteRead, a reset) raises from here
                # with the status already in reply and acceptance already said
                raw = resp.read()
            if status not in ok:
                raise RuntimeError(f"{method} {path} -> {status}: {raw[:300]!r}")
        return loads_strict(raw) if raw.strip() else None  # NaN, Infinity and 1e999 are refused
