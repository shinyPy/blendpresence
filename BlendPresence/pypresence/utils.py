"""Util functions that are needed but messy."""

import asyncio
import os
import sys
import tempfile
import socket


def remove_none(d: dict):
    for item in d.copy():
        if isinstance(d[item], dict):
            if len(d[item]):
                d[item] = remove_none(d[item])
            if not len(d[item]):
                del d[item]
        elif d[item] is None:
            del d[item]
    return d


def test_ipc_path(path) -> bool:
    """Tests an IPC pipe to ensure that it actually works"""
    try:
        if sys.platform == "win32":
            with open(path):
                return True
        else:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.connect(path)
                return True
    except OSError:
        return False


def get_ipc_paths(pipe=None) -> list[str]:
    """Returns candidate Discord IPC paths in deterministic order (0..9) without probing/opening pipes."""
    if pipe is not None:
        indices = [str(pipe)]
    else:
        indices = [str(i) for i in range(10)]

    if sys.platform == "win32":
        try:
            discovered = {
                entry.name
                for entry in os.scandir(r"\\?\pipe")
                if entry.name.startswith("discord-ipc-")
            }
        except OSError:
            # Fallback to direct candidate paths if pipe namespace enumeration fails
            return [rf"\\.\pipe\discord-ipc-{idx}" for idx in indices]

        return [
            rf"\\.\pipe\discord-ipc-{idx}"
            for idx in indices
            if f"discord-ipc-{idx}" in discovered
        ]

    if sys.platform in ("linux", "darwin"):
        tempdir = os.environ.get("XDG_RUNTIME_DIR") or (
            f"/run/user/{os.getuid()}"
            if os.path.exists(f"/run/user/{os.getuid()}")
            else tempfile.gettempdir()
        )
        paths = [
            ".",
            "..",
            "snap.discord",
            "app/com.discordapp.Discord",
            "app/com.discordapp.DiscordCanary",
        ]
        candidates: list[str] = []
        seen: set[str] = set()
        for idx in indices:
            name = f"discord-ipc-{idx}"
            for path in paths:
                full_dir = os.path.abspath(os.path.join(tempdir, path))
                candidate = os.path.join(full_dir, name)
                if candidate not in seen and os.path.exists(candidate):
                    seen.add(candidate)
                    candidates.append(candidate)
        return candidates

    return []


# Returns first candidate IPC pipe matching Discord's
def get_ipc_path(pipe=None):
    paths = get_ipc_paths(pipe)
    return paths[0] if paths else None


def get_event_loop(force_fresh: bool = False):
    if sys.platform == "win32":
        if force_fresh:
            return asyncio.ProactorEventLoop()
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.ProactorEventLoop()
        if running.is_closed() or not isinstance(running, asyncio.ProactorEventLoop):
            return asyncio.ProactorEventLoop()
        return running

    if force_fresh:
        return asyncio.new_event_loop()
    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.new_event_loop()
    if running.is_closed():
        return asyncio.new_event_loop()
    return running
