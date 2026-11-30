"""Length-prefixed JSON-header and binary-payload TCP framing."""

from __future__ import annotations

import json
import socket
from typing import Any

#: Network byte order and two unsigned 32-bit lengths in each frame prefix.
FRAME_STRUCT_FORMAT = "!II"
#: Number of bytes in the fixed-size frame prefix.
FRAME_HEADER_SIZE = 8
#: Maximum accepted serialized JSON header size.
MAX_HEADER_BYTES = 1024 * 1024
#: Maximum accepted binary payload size.
MAX_PAYLOAD_BYTES = 64 * 1024 * 1024


class ProtocolError(Exception):
    """Raised when a TCP frame is malformed, truncated, or oversized."""


def send_exact(sock: socket.socket, data: bytes) -> None:
    """Send all bytes in *data* over a connected socket.

    :param sock: Connected socket to write to.
    :param data: Bytes to transmit.
    :raises OSError: If the socket write fails.
    :raises ProtocolError: If the peer closes the connection before all bytes
        are sent.
    """
    view = memoryview(data)
    total_sent = 0
    length = len(data)
    while total_sent < length:
        sent = sock.send(view[total_sent:])
        if sent == 0:
            raise ProtocolError("Socket connection closed while sending data")
        total_sent += sent


def recv_exact(sock: socket.socket, nbytes: int) -> bytes:
    """Read exactly *nbytes* from a connected socket.

    :param sock: Connected socket to read from.
    :param nbytes: Number of bytes to receive.
    :returns: The requested bytes.
    :raises ValueError: If ``nbytes`` is negative.
    :raises ProtocolError: If the peer closes before all bytes arrive.
    :raises OSError: If the socket read fails.
    """
    if nbytes < 0:
        raise ValueError("nbytes cannot be negative")
    if nbytes == 0:
        return b""

    chunks: list[bytes] = []
    remaining = nbytes
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ProtocolError(
                f"Unexpected EOF while reading frame ({nbytes - remaining}/{nbytes} bytes received)"
            )
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def send_message(
    sock: socket.socket,
    header: dict[str, Any],
    payload: bytes = b"",
) -> None:
    """Send one framed JSON header and binary payload.

    The frame starts with two network-order unsigned integers: the JSON header
    length and payload length. Each section is subject to the module's size
    limits.

    :param sock: Connected socket to write to.
    :param header: JSON-serializable message header.
    :param payload: Optional bytes-like message body.
    :raises TypeError: If the header or payload has the wrong type.
    :raises ProtocolError: If serialization fails or a size limit is exceeded.
    :raises OSError: If the socket write fails.
    """
    if not isinstance(header, dict):
        raise TypeError("header must be a dict")
    if not isinstance(payload, (bytes, bytearray, memoryview)):
        raise TypeError("payload must be bytes-like")

    payload_bytes = bytes(payload)
    if len(payload_bytes) > MAX_PAYLOAD_BYTES:
        raise ProtocolError(
            f"Payload size {len(payload_bytes)} exceeds limit {MAX_PAYLOAD_BYTES}"
        )

    try:
        header_bytes = json.dumps(header, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ProtocolError(f"Failed to encode header JSON: {exc}") from exc

    if len(header_bytes) > MAX_HEADER_BYTES:
        raise ProtocolError(
            f"Header size {len(header_bytes)} exceeds limit {MAX_HEADER_BYTES}"
        )

    frame = bytearray(FRAME_HEADER_SIZE + len(header_bytes) + len(payload_bytes))
    frame[:FRAME_HEADER_SIZE] = __import__("struct").pack(
        FRAME_STRUCT_FORMAT,
        len(header_bytes),
        len(payload_bytes),
    )
    start_header = FRAME_HEADER_SIZE
    end_header = start_header + len(header_bytes)
    frame[start_header:end_header] = header_bytes
    frame[end_header:] = payload_bytes

    send_exact(sock, bytes(frame))


def recv_message(sock: socket.socket) -> tuple[dict[str, Any], bytes]:
    """Receive and decode one complete frame.

    :param sock: Connected socket to read from.
    :returns: A pair containing the decoded header and raw payload bytes.
    :raises ProtocolError: If the frame is truncated, oversized, or contains
        an invalid JSON header.
    :raises OSError: If the socket read fails.
    """
    import struct

    prefix = recv_exact(sock, FRAME_HEADER_SIZE)
    header_len, payload_len = struct.unpack(FRAME_STRUCT_FORMAT, prefix)

    if header_len > MAX_HEADER_BYTES:
        raise ProtocolError(f"Incoming header size {header_len} exceeds limit {MAX_HEADER_BYTES}")
    if payload_len > MAX_PAYLOAD_BYTES:
        raise ProtocolError(f"Incoming payload size {payload_len} exceeds limit {MAX_PAYLOAD_BYTES}")

    header_bytes = recv_exact(sock, header_len)
    payload_bytes = recv_exact(sock, payload_len)

    try:
        decoded = json.loads(header_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"Invalid JSON header: {exc}") from exc

    if not isinstance(decoded, dict):
        raise ProtocolError("Message header JSON must decode to an object")

    return decoded, payload_bytes