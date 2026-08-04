"""TCP/UDP message protocol for manager-worker communication.

Uses length-prefixed JSON over TCP and plain JSON over UDP.
"""

import json
import struct
import socket
from typing import Any


HEADER_FORMAT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
MAX_MSG_SIZE = 1024 * 1024  # 1 MB


def encode_message(msg: dict[str, Any]) -> bytes:
    """Encode a message dict to bytes (JSON)."""
    return json.dumps(msg).encode("utf-8")


def decode_message(data: bytes) -> dict[str, Any]:
    """Decode bytes to a message dict."""
    return json.loads(data.decode("utf-8"))


def send_message(sock: socket.socket, msg: dict[str, Any]) -> None:
    """Send a length-prefixed JSON message over TCP."""
    payload = encode_message(msg)
    header = struct.pack(HEADER_FORMAT, len(payload))
    sock.sendall(header + payload)


def recv_message(sock: socket.socket) -> dict[str, Any] | None:
    """Receive a length-prefixed JSON message over TCP.

    Returns None if the connection is closed.
    """
    header = _recv_exact(sock, HEADER_SIZE)
    if header is None:
        return None
    (length,) = struct.unpack(HEADER_FORMAT, header)
    if length > MAX_MSG_SIZE:
        raise ValueError(f"Message too large: {length} bytes")
    payload = _recv_exact(sock, length)
    if payload is None:
        return None
    return decode_message(payload)


def _recv_exact(sock: socket.socket, n: int) -> bytes | None:
    """Receive exactly n bytes from a socket. Returns None on closed connection."""
    data = bytearray()
    while len(data) < n:
        try:
            chunk = sock.recv(n - len(data))
        except (ConnectionResetError, OSError):
            return None
        if not chunk:
            return None
        data.extend(chunk)
    return bytes(data)


# Message type constants
MSG_REGISTER = "register"
MSG_REGISTERED = "registered"
MSG_HEARTBEAT = "heartbeat"
MSG_TASK_ASSIGN = "task_assign"
MSG_TASK_RESULT = "task_result"
MSG_SHUTDOWN = "shutdown"
