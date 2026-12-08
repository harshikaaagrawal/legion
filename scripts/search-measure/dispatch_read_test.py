"""The client's two routes: through a stand-in `dispatch proxy` socket with no bearer, and with a
bearer to a stand-in Dispatch on loopback, each stand-in recording what it was sent."""

import json
import os
import socketserver
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import call, patch

from dispatch_read import SEARCH_USER_AGENT, DispatchRefused, DispatchUnanswered, ReadOnlyDispatch


DISPATCH_URL = "https://dispatch.example.invalid"
ISSUE_PATH = "/api/v1/issues/ACME-1"
ISSUE = {"key": "ACME-1", "status": "todo"}
ISSUE_BODY = json.dumps(ISSUE).encode()


class StandIn(BaseHTTPRequestHandler):
    """Records each request's target and headers, and answers with the next of the server's
    answers, else 404."""

    def do_GET(self):
        self.server.requests.append((self.path, self.headers))
        status, body = self.server.answers.pop(0) if self.server.answers else (404, b'{"error": "not found"}')
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if 300 <= status < 400:
            self.send_header("Location", "/api/v1/issues/ACME-2")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args):
        pass


class ReadOnlyDispatchTest(unittest.TestCase):
    def setUp(self):
        self.directory = self.enterContext(tempfile.TemporaryDirectory())
        self.socket = os.path.join(self.directory, "socket")
        self.proxy = self.serve(socketserver.ThreadingUnixStreamServer(self.socket, StandIn))
        self.sleep = self.enterContext(patch("dispatch_read.time")).sleep

    def serve(self, server):
        self.addCleanup(server.server_close)
        server.requests, server.answers = [], []
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        return server

    def loopback(self, *answers):
        server = self.serve(ThreadingHTTPServer(("127.0.0.1", 0), StandIn))
        server.answers = list(answers)
        return server, f"http://127.0.0.1:{server.server_port}"

    def environment(self, **names):
        # clear=True: no DISPATCH_TOKEN, no DISPATCH_TOKEN_FILE and no HTTP proxy reach the client.
        return patch.dict(os.environ, {"DISPATCH_URL": DISPATCH_URL, "DISPATCH_PROXY_SOCKET": self.socket,
                                       **names}, clear=True)

    def test_a_read_goes_through_the_proxy_socket_with_no_bearer(self):
        self.proxy.answers = [(200, ISSUE_BODY), (200, b"raw \xff bytes")]
        with self.environment():
            client = ReadOnlyDispatch()
            self.assertEqual(client.get(ISSUE_PATH), ISSUE)
            self.assertEqual(client.get_bytes(ISSUE_PATH), b"raw \xff bytes")
        self.assertEqual([path for path, _ in self.proxy.requests], [ISSUE_PATH, ISSUE_PATH])
        for _, headers in self.proxy.requests:
            self.assertIsNone(headers.get("Authorization"))

    def test_the_user_agent_goes_through_the_proxy_socket(self):
        self.proxy.answers = [(200, ISSUE_BODY)]
        with self.environment():
            ReadOnlyDispatch(user_agent=SEARCH_USER_AGENT).get(ISSUE_PATH)
        (_, headers), = self.proxy.requests
        self.assertEqual(headers.get("User-Agent"), SEARCH_USER_AGENT)

    def test_an_answer_below_500_that_is_not_2xx_is_refused_at_once(self):
        for status in (404, 302):
            with self.subTest(status=status):
                self.proxy.requests.clear()
                self.proxy.answers = [(status, b'{"error": "no"}'), (200, ISSUE_BODY)]
                with self.environment(), self.assertRaises(DispatchRefused) as refusal:
                    ReadOnlyDispatch().get(ISSUE_PATH)
                self.assertEqual(refusal.exception.status, status)
                self.assertEqual(refusal.exception.body, '{"error": "no"}')
                self.assertEqual([path for path, _ in self.proxy.requests], [ISSUE_PATH])
        self.sleep.assert_not_called()

    def test_a_5xx_is_tried_again(self):
        self.proxy.answers = [(503, b"busy"), (200, ISSUE_BODY)]
        with self.environment():
            self.assertEqual(ReadOnlyDispatch().get(ISSUE_PATH), ISSUE)
        self.assertEqual([path for path, _ in self.proxy.requests], [ISSUE_PATH, ISSUE_PATH])
        self.assertEqual(self.sleep.call_args_list, [call(1.0)])

    def test_five_5xx_answers_leave_the_read_unanswered(self):
        self.proxy.answers = [(503, b"busy")] * 5
        with self.environment(), self.assertRaises(DispatchUnanswered) as unanswered:
            ReadOnlyDispatch().get(ISSUE_PATH)
        self.assertEqual(unanswered.exception.status, 503)
        self.assertEqual(len(self.proxy.requests), 5)
        self.assertEqual(self.sleep.call_args_list, [call(1.0), call(2.0), call(3.0), call(4.0)])

    def test_a_socket_nothing_listens_on_is_tried_again(self):
        absent = os.path.join(self.directory, "absent")
        with self.environment(DISPATCH_PROXY_SOCKET=absent), self.assertRaises(DispatchUnanswered) as unanswered:
            ReadOnlyDispatch().get(ISSUE_PATH, tries=2)
        self.assertIsNone(unanswered.exception.status)
        self.assertEqual(self.sleep.call_args_list, [call(1.0)])

    def test_dispatch_url_with_a_named_token_keeps_the_bearer(self):
        server, url = self.loopback((200, ISSUE_BODY))
        with self.environment(DISPATCH_URL=url):
            self.assertEqual(ReadOnlyDispatch(token="t").get(ISSUE_PATH), ISSUE)
        (path, headers), = server.requests
        self.assertEqual(path, ISSUE_PATH)
        self.assertEqual(headers.get("Authorization"), "Bearer t")
        self.assertEqual(self.proxy.requests, [])

    def test_a_server_other_than_dispatch_url_keeps_the_bearer(self):
        server, url = self.loopback((200, ISSUE_BODY))
        with self.environment(DISPATCH_TOKEN="t"):
            self.assertEqual(ReadOnlyDispatch(base=url).get(ISSUE_PATH), ISSUE)
        (path, headers), = server.requests
        self.assertEqual(path, ISSUE_PATH)
        self.assertEqual(headers.get("Authorization"), "Bearer t")
        self.assertEqual(self.proxy.requests, [])

    def test_dispatch_url_named_with_a_trailing_slash_goes_through_the_proxy_socket(self):
        self.proxy.answers = [(200, ISSUE_BODY)]
        with self.environment():
            self.assertEqual(ReadOnlyDispatch(base=DISPATCH_URL + "/").get(ISSUE_PATH), ISSUE)
        self.assertEqual([path for path, _ in self.proxy.requests], [ISSUE_PATH])

    def test_the_base_through_the_proxy_is_dispatch_url_without_its_trailing_slash(self):
        self.proxy.answers = [(200, ISSUE_BODY)]
        with self.environment(DISPATCH_URL=DISPATCH_URL + "/"):
            client = ReadOnlyDispatch()
            self.assertEqual(client.get(ISSUE_PATH), ISSUE)
        self.assertEqual(client.base, DISPATCH_URL)
        self.assertEqual([path for path, _ in self.proxy.requests], [ISSUE_PATH])


if __name__ == "__main__":
    unittest.main()
