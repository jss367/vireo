"""A threaded test WSGI server whose teardown waits for in-flight requests.

The browser fixtures need a threaded server — the shipped app serves through
waitress with 16 threads, and a single-threaded test server makes every page
load queue behind whatever else the page requested.

Threading costs one guarantee, though, and this module buys it back.
``BaseServer.shutdown()`` finishes the handler it is currently running before
it returns, so with the old single-threaded server no request could still be
in flight once the fixture moved on to ``_cleanup_app_resources()`` and
``db.close()``. Under ``ThreadingMixIn`` the handler runs on its own thread:
``shutdown()`` only stops the accept loop, and ``server_close()`` skips its
join because werkzeug sets ``daemon_threads = True`` (which makes
``block_on_close`` False).

That gap is reachable. Tests may assert on a *request* rather than its
response — ``test_folder_tree_reveal_fires_endpoint`` returns as soon as the
POST to ``/api/files/reveal`` is observed, while the handler can still spend
up to five seconds inside ``subprocess.run(..., timeout=5)``. Without a drain
the fixture tears the app down underneath that handler and the next test
starts while it is still running.

Connections stay open between requests, as they do under waitress. A page
loads a couple of hundred modules, and a closed connection holds its client
port for 30 seconds on macOS, so a connection per request lets one busy suite
use every port on the machine. An open connection with no request running does
not count as in flight, and the drain closes it.
"""
import contextlib
import socket
import threading
import time
import warnings

from werkzeug.serving import ThreadedWSGIServer, WSGIRequestHandler


class KeepAliveRequestHandler(WSGIRequestHandler):
    """Reuse a connection after a GET whose response has a known length.

    Werkzeug closes the connection after every response because it cannot tell
    unread request body from the next request. A GET without a body has nothing
    unread. Every other request, and a stream without a length such as SSE,
    still closes its connection.
    """

    protocol_version = "HTTP/1.1"
    # A small response must not wait for the client to acknowledge its headers.
    disable_nagle_algorithm = True
    _between_requests = False

    def handle(self):
        with contextlib.suppress(ConnectionError, TimeoutError):
            self.close_connection = True
            self.handle_one_request()
            while not self.close_connection and self.server.wait_for_next_request(self.connection):
                self._between_requests = True
                self.handle_one_request()

    def parse_request(self):
        # The request line has arrived, so the connection is in use again.
        if self._between_requests:
            self._between_requests = False
            if not self.server.next_request_started(self.connection):
                self.close_connection = True
                return False
        return super().parse_request()

    def run_wsgi(self):
        has_body = "Transfer-Encoding" in self.headers or self.headers.get("Content-Length", "0") != "0"
        if self.command != "GET" or has_body:
            super().run_wsgi()
            self.close_connection = True
            return
        started = []

        def start_response(status, headers, exc_info=None):
            started[:] = [status, headers]

        # Flask turns an exception in a view into a 500 response.
        body = self.server.app(self.make_environ(), start_response)
        try:
            chunks = iter(body)
            # A generator may call start_response as late as its first chunk.
            first = next(chunks, b"")
            status, headers = started
            code, _, message = status.partition(" ")
            self.send_response(int(code), message)
            for name, value in headers:
                self.send_header(name, value)
            known_length = int(code) in {204, 304} or any(name.lower() == "content-length" for name, _ in headers)
            if not known_length:
                self.close_connection = True
            if self.close_connection:
                self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(first)
            for chunk in chunks:
                self.wfile.write(chunk)
        except BaseException:
            self.close_connection = True
            raise
        finally:
            if hasattr(body, "close"):
                body.close()


class DrainingWSGIServer(ThreadedWSGIServer):
    """``ThreadedWSGIServer`` that can wait for its running requests."""

    def __init__(self, host, port, app, handler=KeepAliveRequestHandler, **kwargs):
        super().__init__(host, port, app, handler, **kwargs)
        self._in_flight_cond = threading.Condition()
        self._in_flight = 0
        self._live_threads = set()
        # Open connections with no request running.
        self._idle = set()
        self._draining = False

    def process_request(self, request, client_address):
        # Count the request here, on the accept loop, *before* ThreadingMixIn
        # creates the handler thread. Counting inside the handler instead
        # would leave a window with no coverage: Thread.start() waits only
        # for _bootstrap_inner to reach _started.set(), which happens before
        # it calls run(), so start() can return while the handler body has
        # not begun. A drain racing that window would see nothing in flight
        # and let teardown proceed under a request that is about to run.
        with self._in_flight_cond:
            self._in_flight += 1
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._finish(request)
            raise

    def process_request_thread(self, request, client_address):
        current = threading.current_thread()
        with self._in_flight_cond:
            self._live_threads.add(current)
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._finish(request)

    def _finish(self, request):
        with self._in_flight_cond:
            if request in self._idle:
                self._idle.discard(request)
            else:
                self._request_done()

    def _request_done(self):
        """Uncount this thread's request. The caller holds the condition."""
        self._live_threads.discard(threading.current_thread())
        self._in_flight -= 1
        if self._in_flight <= 0:
            self._in_flight_cond.notify_all()

    def wait_for_next_request(self, connection):
        """Mark an open connection idle. False when it should close instead."""
        with self._in_flight_cond:
            if self._draining:
                return False
            self._idle.add(connection)
            self._request_done()
            return True

    def next_request_started(self, connection):
        """Count a reused connection's request. False once draining began."""
        with self._in_flight_cond:
            self._idle.discard(connection)
            self._live_threads.add(threading.current_thread())
            self._in_flight += 1
            return not self._draining

    def in_flight_count(self):
        with self._in_flight_cond:
            return self._in_flight

    def drain(self, timeout=10.0):
        """Wait for in-flight requests. Returns a label per straggler.

        Bounded on purpose: an unbounded wait would hang the whole suite on
        a wedged handler, and an SSE stream (which pins its thread for the
        life of the connection) would never finish at all.
        """
        deadline = time.monotonic() + timeout
        with self._in_flight_cond:
            self._draining = True
            for connection in self._idle:
                with contextlib.suppress(OSError):
                    connection.shutdown(socket.SHUT_RDWR)
            while self._in_flight > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    named = sorted(t.name for t in self._live_threads)
                    # A counted request whose handler has not reached its
                    # body yet has no thread to name.
                    unnamed = self._in_flight - len(named)
                    return named + ["<handler not started>"] * max(unnamed, 0)
                self._in_flight_cond.wait(timeout=remaining)
        return []


def start_server(app, host="127.0.0.1", port=0):
    """Serve ``app`` on a background thread. Returns ``(server, thread, url)``."""
    server = DrainingWSGIServer(host, port, app)
    bound_port = server.socket.getsockname()[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread, f"http://{host}:{bound_port}"


def stop_server(server, thread, drain_timeout=10.0):
    """Stop accepting, drain in-flight handlers, then close the socket.

    Call this before tearing down anything a handler might touch (app
    resources, the fixture's Database), so the pre-threading invariant —
    no request is running once teardown proceeds — still holds.
    """
    server.shutdown()
    thread.join(timeout=5)
    stragglers = server.drain(timeout=drain_timeout)
    if stragglers:
        warnings.warn(
            "E2E server still had %d request handler(s) running after %.0fs: %s. "
            "Teardown is proceeding, so this test's app resources may be closed "
            "underneath them." % (
                len(stragglers), drain_timeout, ", ".join(stragglers),
            ),
            stacklevel=2,
        )
    server.server_close()
