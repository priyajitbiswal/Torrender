"""Bencode encoder and decoder for ``.torrent`` files and tracker responses.

Bencode supports four data types:
- Integers: ``i<number>e`` (e.g. ``i42e``, ``i-7e``)
- Byte strings: ``<length>:<bytes>`` (e.g. ``5:hello``)
- Lists: ``l<items>e`` (e.g. ``l5:helloi42ee``)
- Dictionaries: ``d<key><value>...e`` with keys sorted lexicographically
"""

from typing import TypeAlias

BencodeValue: TypeAlias = int | bytes | list["BencodeValue"] | dict[bytes, "BencodeValue"]


class BencodeError(ValueError):
    """Raised when bencoded data is malformed or cannot be encoded."""


def _parse_int(data: bytes, index: int) -> tuple[int, int]:
    """Parse a bencoded integer starting at ``index`` (which points to ``b'i'``)."""
    end = data.find(b"e", index + 1)
    if end == -1:
        raise BencodeError(f"Unterminated integer starting at index {index}")

    raw_number = data[index + 1:end]
    if not raw_number:
        raise BencodeError(f"Empty integer at index {index}")

    # BitTorrent spec forbids "-0" and leading zeros like "03" or "-03".
    if raw_number == b"-0":
        raise BencodeError(f"Invalid negative zero at index {index}")
    digits = raw_number[1:] if raw_number.startswith(b"-") else raw_number
    if not digits or not digits.isdigit():
        raise BencodeError(f"Invalid integer {raw_number!r} at index {index}")
    if len(digits) > 1 and digits.startswith(b"0"):
        raise BencodeError(f"Leading zero in integer {raw_number!r} at index {index}")

    return int(raw_number), end + 1


def _parse_bytes(data: bytes, index: int) -> tuple[bytes, int]:
    """Parse a length-prefixed byte string starting at ``index``."""
    colon = data.find(b":", index)
    if colon == -1:
        raise BencodeError(f"Missing ':' in byte string starting at index {index}")

    raw_length = data[index:colon]
    if not raw_length or not raw_length.isdigit():
        raise BencodeError(f"Invalid byte string length {raw_length!r} at index {index}")
    if len(raw_length) > 1 and raw_length.startswith(b"0"):
        raise BencodeError(f"Leading zero in string length {raw_length!r} at index {index}")

    length = int(raw_length)
    start = colon + 1
    end = start + length
    if end > len(data):
        raise BencodeError(
            f"Unexpected end of data: needed {length} bytes at index {start}"
        )

    return data[start:end], end


def _parse_list(data: bytes, index: int) -> tuple[list[BencodeValue], int]:
    """Parse a bencoded list starting at ``index`` (which points to ``b'l'``)."""
    items: list[BencodeValue] = []
    cursor = index + 1

    while cursor < len(data) and data[cursor:cursor + 1] != b"e":
        value, cursor = _parse_any(data, cursor)
        items.append(value)

    if cursor >= len(data):
        raise BencodeError(f"Unterminated list starting at index {index}")

    return items, cursor + 1


def _parse_dict(data: bytes, index: int) -> tuple[dict[bytes, BencodeValue], int]:
    """Parse a bencoded dictionary starting at ``index`` (which points to ``b'd'``)."""
    result: dict[bytes, BencodeValue] = {}
    cursor = index + 1

    while cursor < len(data) and data[cursor:cursor + 1] != b"e":
        if not chr(data[cursor]).isdigit():
            raise BencodeError(f"Dictionary key must be a byte string at index {cursor}")
        key, cursor = _parse_bytes(data, cursor)
        if cursor >= len(data):
            raise BencodeError(f"Missing value for key {key!r} at index {cursor}")
        value, cursor = _parse_any(data, cursor)
        result[key] = value

    if cursor >= len(data):
        raise BencodeError(f"Unterminated dictionary starting at index {index}")

    return result, cursor + 1


def _parse_any(data: bytes, index: int) -> tuple[BencodeValue, int]:
    """Dispatch to the appropriate parser based on the marker byte at ``index``."""
    if index >= len(data):
        raise BencodeError(f"Unexpected end of data at index {index}")

    token = data[index:index + 1]
    if token == b"i":
        return _parse_int(data, index)
    if token == b"l":
        return _parse_list(data, index)
    if token == b"d":
        return _parse_dict(data, index)
    if token.isdigit():
        return _parse_bytes(data, index)

    raise BencodeError(f"Invalid bencode token {token!r} at index {index}")


def bdecode_prefix(data: bytes) -> tuple[BencodeValue, int]:
    """Decode one bencoded value from the start of ``data`` and return ``(value, next_index)``."""
    if not isinstance(data, bytes):
        raise BencodeError("Input to bdecode_prefix must be bytes")
    if not data:
        raise BencodeError("Cannot decode empty input")
    return _parse_any(data, 0)


def bdecode(data: bytes) -> BencodeValue:
    """Decode a bencoded byte string into Python objects.

    Args:
        data: Complete bencoded payload as ``bytes``.

    Returns:
        The decoded Python value (``int``, ``bytes``, ``list``, or ``dict``).

    Raises:
        BencodeError: If ``data`` is empty, malformed, or has trailing bytes.
    """
    if not isinstance(data, bytes):
        raise BencodeError("Input to bdecode must be bytes")
    if not data:
        raise BencodeError("Cannot decode empty input")

    result, next_index = _parse_any(data, 0)
    if next_index != len(data):
        raise BencodeError(f"Extra trailing bytes starting at index {next_index}")

    return result


def bencode(value: object) -> bytes:
    """Encode Python objects into a bencoded byte string.

    ``str`` values and ``str`` dictionary keys are encoded using UTF-8.
    Dictionary keys are sorted lexicographically as required by the spec.
    """
    # Check bool before int because bool is a subclass of int in Python.
    if isinstance(value, bool):
        raise BencodeError("Booleans are not a valid bencode type")

    if isinstance(value, int):
        return b"i" + str(value).encode("ascii") + b"e"

    if isinstance(value, (bytes, bytearray)):
        raw = bytes(value)
        return str(len(raw)).encode("ascii") + b":" + raw

    if isinstance(value, str):
        encoded = value.encode("utf-8")
        return str(len(encoded)).encode("ascii") + b":" + encoded

    if isinstance(value, (list, tuple)):
        encoded_items = b"".join(bencode(item) for item in value)
        return b"l" + encoded_items + b"e"

    if isinstance(value, dict):
        normalized_items: list[tuple[bytes, object]] = []
        seen_keys: set[bytes] = set()

        for key, item_value in value.items():
            if isinstance(key, bytes):
                raw_key = key
            elif isinstance(key, str):
                raw_key = key.encode("utf-8")
            else:
                raise BencodeError(f"Dictionary keys must be bytes or str, got {type(key)}")

            if raw_key in seen_keys:
                raise BencodeError(f"Duplicate encoded dictionary key: {raw_key!r}")
            seen_keys.add(raw_key)
            normalized_items.append((raw_key, item_value))

        # BEP 3 requires dictionary keys to be sorted as raw byte strings.
        normalized_items.sort(key=lambda pair: pair[0])
        body = b"".join(bencode(k) + bencode(v) for k, v in normalized_items)
        return b"d" + body + b"e"

    raise BencodeError(f"Unsupported type for bencoding: {type(value).__name__}")
