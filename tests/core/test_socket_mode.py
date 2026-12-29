import os
from pathlib import Path
import socket
import ssl
import struct
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from queue import Queue
from unittest.mock import Mock, patch

from slack_sdk.socket_mode.builtin.connection import Connection

from seosoyoung.core.socket_mode import FreshReaderSocketModeClient

FRAME = b"\x81\x02{}"


def check_reconnect(first, second):
    events = Queue()

    def record(value):
        events.put((threading.current_thread(), value))

    client = FreshReaderSocketModeClient(
        app_token="test",
        auto_reconnect_enabled=False,
        on_message_listeners=[record],
        on_error_listeners=[record],
    )
    client.wss_uri = "wss://example.invalid"
    sockets = iter((first, second))

    def connect(session):
        session.sock = next(sockets)

    with closing(client), patch.object(Connection, "connect", connect), patch.object(Connection, "check_state"):
        client.connect()
        reader, failure = events.get(timeout=5)
        assert isinstance(failure, ConnectionError)
        client.connect()
        next_reader, message = events.get(timeout=5)
        assert message == "{}"
        assert next_reader is not reader
        return failure


def test_thread_local_error_does_not_follow_reconnect():
    errors = threading.local()

    def fail(size):
        errors.broken = True
        raise BrokenPipeError()

    def receive(size):
        if getattr(errors, "broken", False):
            raise BrokenPipeError()
        return FRAME

    first, second = Mock(), Mock()
    first.recv.side_effect = fail
    second.recv.side_effect = receive
    assert isinstance(check_reconnect(first, second), BrokenPipeError)


@contextmanager
def tls_pair(server_ctx, client_ctx):
    with socket.create_server(("127.0.0.1", 0)) as listener, ThreadPoolExecutor(1) as pool:
        with socket.create_connection(listener.getsockname(), timeout=2) as raw:
            peer, _ = listener.accept()
            peer.settimeout(2)
            wrapped = pool.submit(server_ctx.wrap_socket, peer, server_side=True)
            with client_ctx.wrap_socket(raw, server_hostname="localhost") as client, wrapped.result() as server:
                yield client, server


def test_tls_reset_then_healthy_frame(tmp_path):
    cert, key = tmp_path / "cert.pem", tmp_path / "key.pem"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes",
        "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
        "-keyout", key, "-out", cert, "-days", "1",
    ], check=True, capture_output=True, timeout=10)
    server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_ctx.num_tickets = 0
    server_ctx.load_cert_chain(cert, key)
    client_ctx = ssl.create_default_context(cafile=cert)
    with tls_pair(server_ctx, client_ctx) as (first, failed_peer), tls_pair(server_ctx, client_ctx) as (second, peer):
        failed_peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        failed_peer.close()
        sender = threading.Timer(0.5, peer.sendall, args=(FRAME,))
        sender.start()
        try:
            check_reconnect(first, second)
        finally:
            sender.join()


def test_handler_lifecycle():
    env = dict(os.environ, PYTHONPATH=str(Path(__file__).parents[2] / "src"))
    subprocess.run([sys.executable, "-c", """
from threading import Event, current_thread
from slack_bolt import App
from slack_sdk.socket_mode.builtin.connection import Connection
from seosoyoung.core.socket_mode import FreshReaderSocketModeClient, create_socket_mode_handler

handler = create_socket_mode_handler(App(token="test", token_verification_enabled=False), "test")
client = handler.client
assert isinstance(client, FreshReaderSocketModeClient)
assert client.socket_mode_request_listeners == [handler.handle]
started = Event()
readers = []

def receive(state):
    readers.append(current_thread())
    started.set()
    while not state.terminated:
        Event().wait(0.01)

session = Connection("wss://example.invalid", client.logger)
session.is_active = lambda: True
session.run_until_completion = receive
client.current_session = session
assert started.wait(3)
handler.close()
assert not client.current_session_runner.is_alive()
assert not readers[0].is_alive()
"""], env=env, check=True, timeout=10)
