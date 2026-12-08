#!/usr/bin/env python3
"""The read-only Dispatch client the search-measure scripts share.

Every call here is a GET, to the server the caller names or else DISPATCH_URL, by one of two
routes, so no URL and no token is ever written into this repository:

- Through `dispatch proxy` (`dispatch proxy --help`): where DISPATCH_PROXY_SOCKET is set, the
  caller names no token, and the server is DISPATCH_URL, each GET goes to that unix socket with no
  bearer, and the proxy sends it to the session's Dispatch with the session's broker token.
- With a bearer, in every other case: the token the caller names, else the trimmed contents of
  the file DISPATCH_TOKEN_FILE names (DISPATCH_TOKEN is read when the file is not set). A server
  other than DISPATCH_URL is always read this way, since the proxy sends to the session's
  Dispatch alone.
"""

import http.client
import io
import json
import os
import queue
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

SEARCH_QUALITY_VERSION = "1"
SEARCH_USER_AGENT = f"dispatch-search-quality/{SEARCH_QUALITY_VERSION}"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        # A redirect is not a 200 answer, and must not send the bearer to another route.
        return None


def _origin(url):
    parts = urllib.parse.urlsplit(url)
    if not parts.hostname or parts.username is not None or parts.password is not None:
        raise ValueError("expected a host without user information")
    default_port = {"http": 80, "https": 443}.get(parts.scheme)
    if default_port is None:
        raise ValueError("expected an HTTP(S) origin")
    port = parts.port
    return parts.scheme, parts.hostname, default_port if port is None else port


class _SameOriginRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        try:
            same_origin = _origin(req.full_url) == _origin(newurl)
        except ValueError:
            same_origin = False
        if not same_origin:
            fp.close()
            raise DispatchRefused(code, "redirect to another origin")
        redirect = super().redirect_request(req, fp, code, msg, headers, newurl)
        bearer = req.get_header("Authorization")
        if redirect is not None and bearer is not None:
            redirect.add_unredirected_header("Authorization", bearer)
        return redirect


class _ProxyConnection(http.client.HTTPConnection):
    """A connection to `dispatch proxy`'s unix socket. The proxy reads no host, so the Host
    header names "dispatch", as `dispatch proxy --help` writes it."""

    def __init__(self, socket_path, timeout):
        super().__init__("dispatch", timeout=timeout)
        self.socket_path = socket_path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.socket_path)


class ReadOnlyDispatch:

    def __init__(self, base=None, token=None, timeout=120.0, user_agent=None):
        dispatch_url = os.environ.get("DISPATCH_URL")
        base = base or dispatch_url
        if not base:
            raise RuntimeError("DISPATCH_URL is required")
        self.base = base.rstrip("/")
        proxy_socket = os.environ.get("DISPATCH_PROXY_SOCKET")
        if not token and proxy_socket and dispatch_url and self.base == dispatch_url.rstrip("/"):
            # The proxy sends to the session's Dispatch alone, so any other server is read with a
            # bearer, and so is this one when the caller names a token.
            self.proxy_socket, self.token = proxy_socket, None
        else:
            self.proxy_socket, self.token = None, token or _token()
        self.timeout = timeout
        self.user_agent = user_agent
        self.opener = urllib.request.build_opener(_SameOriginRedirect())

    def get(self, path, tries=5):
        return self._get(path, tries, json.load)

    def get_bytes(self, path, tries=5):
        return self._get(path, tries, lambda answer: answer.read())

    def _get(self, path, tries, decode):
        last, status = None, None
        headers = {}
        if self.user_agent is not None:
            headers["User-Agent"] = self.user_agent
        send = self._send_proxied if self.proxy_socket else self._send
        for attempt in range(tries):
            if attempt:
                time.sleep(1.0 * attempt)
            try:
                return send(path, headers, decode)
            except DispatchRefused:
                raise
            except urllib.error.HTTPError as error:
                body = error.read()[:400].decode("utf-8", "replace")
                last, status = f"{error.code} {body}", error.code
                if error.code < 500:
                    raise DispatchRefused(error.code, body) from error
            except Exception as error:  # noqa: BLE001 - a transport error is worth another try
                last, status = repr(error), None
        raise DispatchUnanswered(path, status, last)

    def _send(self, path, headers, decode):
        request = urllib.request.Request(self.base + path, headers=headers, method="GET")
        # urllib does not copy unredirected headers into a new request.
        request.add_unredirected_header("Authorization", "Bearer " + self.token)
        with self.opener.open(request, timeout=self.timeout) as answer:
            return decode(answer)

    def _send_proxied(self, path, headers, decode):
        """One GET through `dispatch proxy`'s socket, which adds the session's broker token.

        The proxy follows no redirect, and a redirect is not a 200 answer. Any answer that is not
        2xx raises as urllib's opener raises one, so both routes share _get's rule for what is
        refused and what is tried again.
        """
        connection = _ProxyConnection(self.proxy_socket, self.timeout)
        try:
            connection.request("GET", path, headers=headers)
            answer = connection.getresponse()
            if 200 <= answer.status < 300:
                return decode(answer)
            body = answer.read()
        finally:
            connection.close()
        raise urllib.error.HTTPError(self.base + path, answer.status, answer.reason, answer.headers,
                                     io.BytesIO(body))


class DispatchRefused(Exception):

    def __init__(self, status, body):
        super().__init__(f"{status}: {body}")
        self.status = status
        self.body = body


class DispatchUnanswered(RuntimeError):
    """Every try of a GET failed. status is the last try's HTTP status, None for a transport error.

    The message names the path, which for a search holds the query: a record that must carry no
    Dispatch text keeps the class and the status alone.
    """

    def __init__(self, path, status, last):
        super().__init__(f"GET {path}: {last}")
        self.status = status


def _token():
    path = os.environ.get("DISPATCH_TOKEN_FILE")
    if path:
        with open(path) as handle:
            token = handle.read().strip()
        if not token:
            raise RuntimeError("DISPATCH_TOKEN_FILE is empty")
        return token
    token = os.environ.get("DISPATCH_TOKEN", "").strip()
    if not token:
        raise RuntimeError("DISPATCH_TOKEN is required when DISPATCH_TOKEN_FILE is not set")
    return token


def pmap(function, items, workers=12, label=None, every=200):
    """function over items, workers at a time, answers in the order of items.

    An item whose call raises keeps its exception as the answer, so one unreachable issue never
    ends a harvest; the caller counts them.
    """
    answers = [None] * len(items)
    work = queue.Queue()
    for index in range(len(items)):
        work.put(index)
    done = [0]
    lock = threading.Lock()

    def worker():
        while True:
            try:
                index = work.get_nowait()
            except queue.Empty:
                return
            try:
                answers[index] = function(items[index])
            except Exception as error:  # noqa: BLE001 - kept as this item's answer
                answers[index] = error
            with lock:
                done[0] += 1
                if label and done[0] % every == 0:
                    print(f"  {label}: {done[0]}/{len(items)}", file=sys.stderr, flush=True)

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return answers


def require_under_tmpdir(path):
    """Refuse an output directory outside $TMPDIR: a harvest of production is large, and this
    pod keeps everything large on the issue's own volume."""
    tmpdir = os.environ.get("TMPDIR")
    if not tmpdir:
        raise SystemExit("TMPDIR is not set: name the volume the corpus is written to")
    real = os.path.realpath(path)
    if not (real + os.sep).startswith(os.path.realpath(tmpdir) + os.sep):
        raise SystemExit(f"{path} is not under TMPDIR ({tmpdir})")
    return real
