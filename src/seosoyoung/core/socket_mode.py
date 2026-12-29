import os
from threading import Lock, Thread, current_thread
from typing import Optional

from slack_sdk.socket_mode.builtin import SocketModeClient
from slack_sdk.socket_mode.builtin.connection import Connection, ConnectionState


class FreshReaderSocketModeClient(SocketModeClient):
    def __init__(self, *args, **kwargs):
        self._receive_thread_lock = Lock()
        self._receive_thread: Optional[Thread] = None
        self._active_receive_session: Optional[Connection] = None
        super().__init__(*args, **kwargs)

    def _run_current_session(self) -> None:
        if hasattr(SocketModeClient, "_receive_messages"):
            return super()._run_current_session()

        with self._receive_thread_lock:
            if self._receive_thread is not None and self._receive_thread.is_alive():
                return
            session = self.current_session
            state = self.current_session_state
            if (
                session is None
                or self.closed
                or state is None
                or state.terminated
                or not session.is_active()
                or session is self._active_receive_session
            ):
                return
            self._active_receive_session = session
            state.terminated = False
            self._receive_thread = Thread(
                target=self._receive_from_session, args=(session, state), daemon=True
            )
            self._receive_thread.start()

    def _receive_from_session(self, session: Connection, state: ConnectionState) -> None:
        session_id = session.session_id
        self.logger.info(f"Starting to receive messages from a new connection (session id: {session_id})")
        try:
            session.run_until_completion(state)
        except Exception as error:
            state.terminated = True
            self.logger.error(
                f"Failed to start or stop the current session (session id: {session_id}, error: {error})",
                exc_info=self.trace_enabled,
            )
            session.close()
        finally:
            self.logger.info(f"Stopped receiving messages from a connection (session id: {session_id})")

    def close(self) -> None:
        with self._receive_thread_lock:
            self.closed = True
            if self.current_session_state is not None:
                self.current_session_state.terminated = True
            reader = self._receive_thread
        super().close()
        if self.current_session_runner.is_alive():
            self.current_session_runner.shutdown()
        if reader is not None and reader is not current_thread() and reader.is_alive():
            reader.join(timeout=5)


def create_socket_mode_handler(
    app,
    app_token=None,
    logger=None,
    web_client=None,
    proxy=None,
    proxy_headers=None,
    auto_reconnect_enabled=True,
    trace_enabled=False,
    all_message_trace_enabled=False,
    ping_pong_trace_enabled=False,
    ping_interval=10,
    receive_buffer_size=1024,
    concurrency=10,
):
    from slack_bolt.adapter.socket_mode.builtin import SocketModeHandler as _BuiltinSocketModeHandler

    class FreshReaderHandler(_BuiltinSocketModeHandler):
        def __init__(self):
            self.app = app
            self.app_token = app_token or os.environ["SLACK_APP_TOKEN"]
            self.client = FreshReaderSocketModeClient(
                app_token=self.app_token,
                logger=logger if logger is not None else app.logger,
                web_client=web_client if web_client is not None else app.client,
                proxy=proxy if proxy is not None else app.client.proxy,
                proxy_headers=proxy_headers,
                auto_reconnect_enabled=auto_reconnect_enabled,
                trace_enabled=trace_enabled,
                all_message_trace_enabled=all_message_trace_enabled,
                ping_pong_trace_enabled=ping_pong_trace_enabled,
                ping_interval=ping_interval,
                receive_buffer_size=receive_buffer_size,
                concurrency=concurrency,
            )
            self.client.socket_mode_request_listeners.append(self.handle)

    return FreshReaderHandler()
