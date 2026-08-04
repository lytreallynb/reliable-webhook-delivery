"""Tests for common/protocol.py -- TCP/UDP message encoding."""

import socket
import struct
import threading
import time

import pytest

from common.protocol import (
    HEADER_FORMAT,
    HEADER_SIZE,
    MSG_HEARTBEAT,
    MSG_REGISTER,
    MSG_TASK_ASSIGN,
    MSG_TASK_RESULT,
    decode_message,
    encode_message,
    recv_message,
    send_message,
)


class TestEncoding:
    def test_encode_simple_dict(self) -> None:
        data = {"type": "test", "value": 42}
        encoded = encode_message(data)
        assert isinstance(encoded, bytes)
        assert b"test" in encoded

    def test_decode_simple_dict(self) -> None:
        data = {"type": "test", "value": 42}
        encoded = encode_message(data)
        decoded = decode_message(encoded)
        assert decoded == data

    def test_encode_decode_roundtrip(self) -> None:
        msg = {"type": MSG_REGISTER, "worker_id": "w1", "extra": [1, 2, 3]}
        assert decode_message(encode_message(msg)) == msg

    def test_encode_empty_dict(self) -> None:
        msg = {}
        assert decode_message(encode_message(msg)) == {}

    def test_encode_nested_dict(self) -> None:
        msg = {"type": MSG_TASK_ASSIGN, "payload": {"duration_ms": 100, "nested": {"a": 1}}}
        assert decode_message(encode_message(msg)) == msg

    def test_decode_invalid_json_raises(self) -> None:
        with pytest.raises(Exception):
            decode_message(b"not json")


class TestTcpProtocol:
    def _create_socket_pair(self) -> tuple[socket.socket, socket.socket]:
        """Create a connected pair of TCP sockets."""
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        port = server.getsockname()[1]

        client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client.connect(("127.0.0.1", port))
        conn, _ = server.accept()
        server.close()
        return client, conn

    def test_send_recv_message(self) -> None:
        client, conn = self._create_socket_pair()
        try:
            msg = {"type": MSG_REGISTER, "worker_id": "w1"}
            send_message(client, msg)
            received = recv_message(conn)
            assert received == msg
        finally:
            client.close()
            conn.close()

    def test_send_recv_multiple_messages(self) -> None:
        client, conn = self._create_socket_pair()
        try:
            msgs = [
                {"type": MSG_REGISTER, "worker_id": "w1"},
                {"type": MSG_TASK_RESULT, "task_id": "t1", "status": "success"},
                {"type": MSG_HEARTBEAT, "worker_id": "w1"},
            ]
            for m in msgs:
                send_message(client, m)
            for m in msgs:
                assert recv_message(conn) == m
        finally:
            client.close()
            conn.close()

    def test_recv_returns_none_on_close(self) -> None:
        client, conn = self._create_socket_pair()
        client.close()
        result = recv_message(conn)
        assert result is None
        conn.close()

    def test_send_large_message(self) -> None:
        client, conn = self._create_socket_pair()
        try:
            msg = {"type": "test", "data": "x" * 10000}
            send_message(client, msg)
            received = recv_message(conn)
            assert received == msg
        finally:
            client.close()
            conn.close()

    def test_header_size_is_4_bytes(self) -> None:
        assert HEADER_SIZE == 4
        assert HEADER_FORMAT == "!I"


class TestMessageConstants:
    def test_message_types_are_strings(self) -> None:
        assert isinstance(MSG_REGISTER, str)
        assert isinstance(MSG_HEARTBEAT, str)
        assert isinstance(MSG_TASK_ASSIGN, str)
        assert isinstance(MSG_TASK_RESULT, str)

    def test_message_types_are_distinct(self) -> None:
        types = [MSG_REGISTER, MSG_HEARTBEAT, MSG_TASK_ASSIGN, MSG_TASK_RESULT]
        assert len(set(types)) == len(types)
