"""Bencode encoder/decoder for parsing .torrent files."""


def parse_int(data, i):
    assert data[i] == ord('i')
    i += 1
    j = data.index(b'e', i)
    return int(data[i:j].decode()), j + 1


def parse_str(data, i):
    j = data.index(b':', i)
    length = int(data[i:j])
    j += 1
    return data[j:j + length], j + length


def parse_list(data, i):
    assert data[i] == ord('l')
    i += 1
    arr = []
    while i < len(data) and data[i] != ord('e'):
        val, i = parse_any(data, i)
        arr.append(val)
    return arr, i + 1


def parse_dict(data, i):
    assert data[i] == ord('d')
    i += 1
    d = {}
    while i < len(data) and data[i] != ord('e'):
        key, i = parse_str(data, i)
        val, i = parse_any(data, i)
        d[key] = val
    return d, i + 1


def parse_any(data, i):
    if data[i] == ord('i'):
        return parse_int(data, i)
    elif data[i] == ord('l'):
        return parse_list(data, i)
    elif data[i] == ord('d'):
        return parse_dict(data, i)
    elif chr(data[i]).isdigit():
        return parse_str(data, i)
    else:
        raise ValueError(f"Invalid bencode type at index {i}: {chr(data[i])}")


def bdecode(data):
    """Decode a bencoded byte string into Python objects."""
    if not isinstance(data, bytes):
        raise ValueError("Input must be a byte string")
    if not data:
        raise ValueError("Empty input")

    result, index = parse_any(data, 0)
    if index < len(data):
        raise ValueError(f"Extra data after parsing at index {index}")
    return result


def bencode(data):
    """Encode Python objects into a bencoded byte string."""
    if isinstance(data, int):
        return b'i' + str(data).encode() + b'e'
    elif isinstance(data, bytes):
        return str(len(data)).encode() + b':' + data
    elif isinstance(data, str):
        encoded = data.encode('utf-8')
        return str(len(encoded)).encode() + b':' + encoded
    elif isinstance(data, list):
        return b'l' + b''.join(bencode(item) for item in data) + b'e'
    elif isinstance(data, dict):
        # BitTorrent spec requires sorted keys
        result = b'd'
        for key in sorted(data.keys()):
            k = key if isinstance(key, bytes) else key.encode('utf-8')
            result += bencode(k) + bencode(data[key])
        return result + b'e'
    else:
        raise ValueError(f"Unsupported type for bencoding: {type(data)}")
