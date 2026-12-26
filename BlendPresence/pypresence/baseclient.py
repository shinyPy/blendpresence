from __future__ import annotations

import asyncio
import ctypes
import inspect
import json
import struct
import sys
import time

# TODO: Get rid of this import * lol
from .exceptions import (
    PyPresenceException,
    InvalidArgument,
    InvalidPipe,
    PipeClosed,
    ConnectionTimeout,
    ResponseTimeout,
    DiscordNotFound,
    InvalidID,
    DiscordError,
    ServerError,
)
from .payloads import Payload
from .utils import get_ipc_paths, get_event_loop

ERROR_PIPE_BUSY = 231


def _wait_named_pipe(ipc_path: str, timeout_ms: int) -> bool:
    if sys.platform != "win32":
        return False
    try:
        return bool(
            ctypes.windll.kernel32.WaitNamedPipeW(ipc_path, max(1, int(timeout_ms)))
        )
    except Exception:
        return False


class BaseClient:

    def __init__(self, client_id: str, **kwargs):
        loop = kwargs.get("loop", None)
        handler = kwargs.get("handler", None)
        self.pipe = kwargs.get("pipe", None)
        self.isasync = kwargs.get("isasync", False)
        self.connection_timeout = kwargs.get("connection_timeout", 30)
        self.response_timeout = kwargs.get("response_timeout", 10)

        client_id = str(client_id)

        if loop is not None:
            self.update_event_loop(loop)
        else:
            self.update_event_loop(get_event_loop())

        self.sock_reader: asyncio.StreamReader | None = None
        self.sock_writer: asyncio.StreamWriter | None = None

        self.client_id = client_id

        if handler is not None:
            if not inspect.isfunction(handler):
                raise PyPresenceException("Error handler must be a function.")
            args = inspect.getfullargspec(handler).args
            if args[0] == "self":
                args = args[1:]
            if len(args) != 2:
                raise PyPresenceException(
                    "Error handler should only accept two arguments."
                )

            if self.isasync:
                if not inspect.iscoroutinefunction(handler):
                    raise InvalidArgument(
                        "Coroutine",
                        "Subroutine",
                        "You are running async mode - "
                        "your error handler should be awaitable.",
                    )
                err_handler = self._async_err_handle
            else:
                err_handler = self._err_handle

            self.loop.set_exception_handler(err_handler)
            self.handler = handler

        if getattr(self, "on_event", None):  # Tasty bad code ;^)
            self._events_on = True
        else:
            self._events_on = False

    def update_event_loop(self, loop):
        # noinspection PyAttributeOutsideInit
        self.loop = loop
        asyncio.set_event_loop(self.loop)

    def _err_handle(self, loop, context: dict):
        result = self.handler(context["exception"], context["future"])
        if inspect.iscoroutinefunction(self.handler):
            loop.run_until_complete(result)

    # noinspection PyUnusedLocal
    async def _async_err_handle(self, loop, context: dict):
        await self.handler(context["exception"], context["future"])

    def _close_transport(self):
        if self.sock_writer is not None:
            try:
                self.sock_writer.close()
            except Exception:
                pass
        self.sock_writer = None
        self.sock_reader = None

    async def read_output(self):
        while True:
            try:
                preamble = await asyncio.wait_for(
                    self.sock_reader.readexactly(8), self.response_timeout
                )
                op, length = struct.unpack("<II", preamble)
                data = await asyncio.wait_for(
                    self.sock_reader.readexactly(length), self.response_timeout
                )
            except (
                BrokenPipeError,
                ConnectionResetError,
                asyncio.IncompleteReadError,
                struct.error,
                OSError,
            ):
                self._close_transport()
                raise PipeClosed
            except asyncio.TimeoutError:
                raise ResponseTimeout

            payload = json.loads(data.decode("utf-8"))
            if op == 2:  # CLOSE
                self._close_transport()
                if "code" in payload and "message" in payload:
                    raise DiscordError(payload["code"], payload["message"])
                raise PipeClosed
            if op == 3:  # PING
                self.send_data(4, payload)  # PONG
                continue
            if payload.get("evt") == "ERROR":
                raise ServerError(payload["data"]["message"])
            return payload

    def send_data(self, op: int, payload: dict | Payload):
        if isinstance(payload, Payload):
            payload = payload.data
        payload_bytes = json.dumps(payload).encode("utf-8")

        assert (
            self.sock_writer is not None
        ), "You must connect your client before sending events!"

        self.sock_writer.write(
            struct.pack("<II", op, len(payload_bytes)) + payload_bytes
        )

    async def create_reader_writer(self, ipc_path):
        if sys.platform == "linux" or sys.platform == "darwin":
            try:
                self.sock_reader, self.sock_writer = await asyncio.wait_for(
                    asyncio.open_unix_connection(ipc_path), self.connection_timeout
                )
            except FileNotFoundError:
                raise InvalidPipe
            except asyncio.TimeoutError:
                raise ConnectionTimeout
            except OSError:
                raise InvalidPipe
        elif sys.platform == "win32":
            deadline = time.monotonic() + self.connection_timeout
            max_attempts = 5
            for attempt in range(max_attempts):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise ConnectionTimeout
                self.sock_reader = asyncio.StreamReader(loop=self.loop)
                reader_protocol = asyncio.StreamReaderProtocol(
                    self.sock_reader, loop=self.loop
                )
                try:
                    self.sock_writer, _ = await asyncio.wait_for(
                        self.loop.create_pipe_connection(
                            lambda: reader_protocol, ipc_path
                        ),
                        remaining,
                    )
                    return
                except FileNotFoundError:
                    raise InvalidPipe
                except asyncio.TimeoutError:
                    raise ConnectionTimeout
                except OSError as exc:
                    if (
                        getattr(exc, "winerror", None) == ERROR_PIPE_BUSY
                        and attempt + 1 < max_attempts
                    ):
                        wait_ms = min(
                            2000, max(100, int((deadline - time.monotonic()) * 1000))
                        )
                        if not _wait_named_pipe(ipc_path, wait_ms):
                            await asyncio.sleep(0.05)
                        continue
                    raise InvalidPipe

    async def handshake(self):
        ipc_paths = get_ipc_paths(self.pipe)
        if not ipc_paths:
            raise DiscordNotFound

        last_error: Exception | None = None
        for ipc_path in ipc_paths:
            try:
                await self.create_reader_writer(ipc_path)
                self.send_data(0, {"v": 1, "client_id": self.client_id})
                preamble = await asyncio.wait_for(
                    self.sock_reader.readexactly(8), self.response_timeout
                )
                code, length = struct.unpack("<II", preamble)
                raw_data = await asyncio.wait_for(
                    self.sock_reader.readexactly(length), self.response_timeout
                )
                data = json.loads(raw_data.decode("utf-8"))
                if code == 2 or "code" in data:
                    self._close_transport()
                    if data.get("message") == "Invalid Client ID":
                        raise InvalidID
                    raise DiscordError(
                        data.get("code", 0),
                        data.get("message", "Unknown Discord error"),
                    )
                if self._events_on:
                    self.sock_reader.feed_data = self.on_event
                return
            except (InvalidID, DiscordError):
                raise
            except (
                InvalidPipe,
                PipeClosed,
                ConnectionTimeout,
                ResponseTimeout,
                asyncio.IncompleteReadError,
                asyncio.TimeoutError,
                BrokenPipeError,
                ConnectionResetError,
                OSError,
                struct.error,
                json.JSONDecodeError,
            ) as exc:
                self._close_transport()
                last_error = exc
                continue

        if isinstance(
            last_error, (InvalidPipe, ConnectionTimeout, ResponseTimeout, PipeClosed)
        ):
            raise last_error
        raise DiscordNotFound
