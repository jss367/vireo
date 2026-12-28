"""Tell a running request whether the page or script that sent it is still there.

A client that closes a page or gives up waiting closes its connection, but the
request it sent keeps its thread and its SQLite statement until it finishes.
``client_gone_check`` returns a check that a read can poll to stop early;
``web.app_hooks`` decides which requests use it.

Waitress offers this as ``channel_request_lookahead``. It is off here because
it also drops a request that is still waiting for a thread once its client
disconnects, which would lose a rating or flag set just before leaving a page.
``serve`` instead uses a channel that looks at the socket only when asked, so a
request that never asks always runs to completion.
"""

from __future__ import annotations

import socket
import time
from typing import TYPE_CHECKING

from waitress import serve as waitress_serve
from waitress.channel import HTTPChannel
from waitress.server import BaseWSGIServer, create_server

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from flask import Flask

# Seconds between looks at the socket. SQLite asks far more often than that.
CHECK_EVERY = 0.5


class PeekingChannel(HTTPChannel):
    """An HTTP channel that can see a disconnect while a request is running."""

    def check_client_disconnected(self) -> bool:
        """Whether the client closed the connection.

        Waitress does not read a connection while its request runs, so the
        closed state is only visible by peeking. Peeking leaves any data in
        place for Waitress to read as the next request.
        """
        if not self.connected or self.socket is None:
            return True
        try:
            return self.socket.recv(1, socket.MSG_PEEK) == b""
        except (BlockingIOError, InterruptedError):
            return False
        except OSError:
            return True


def client_gone_check(
    environ: Mapping[str, object], clock: Callable[[], float] = time.monotonic,
) -> Callable[[], bool] | None:
    """A cheap check for this request's client having disconnected.

    ``None`` when the server cannot tell, such as Flask's test client.
    """
    disconnected = environ.get("waitress.client_disconnected")
    if not callable(disconnected):
        return None
    gone = False
    next_look = clock() + CHECK_EVERY

    def client_gone() -> bool:
        nonlocal gone, next_look
        if not gone and clock() >= next_look:
            gone = bool(disconnected())
            next_look = clock() + CHECK_EVERY
        return gone

    return client_gone


def make_server(app: Flask, *, host: str, port: int, threads: int) -> BaseWSGIServer:
    """A listening Waitress server whose requests can see their client leave."""
    server = create_server(app, host=host, port=port, threads=threads)
    if not isinstance(server, BaseWSGIServer):
        raise TypeError(f"{host} names more than one address; serve one")
    server.channel_class = PeekingChannel
    return server


def serve(app: Flask, *, host: str, port: int, threads: int) -> None:
    """Run ``app`` on Waitress until the process ends."""
    waitress_serve(app, _server=lambda _app: make_server(app, host=host, port=port, threads=threads))
