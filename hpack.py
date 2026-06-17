from typing import List, Tuple, Optional, Dict

STATIC_TABLE = [
    (None, None),
    (':authority', ''),
    (':method', 'GET'),
    (':method', 'POST'),
    (':path', '/'),
    (':path', '/index.html'),
    (':scheme', 'http'),
    (':scheme', 'https'),
    (':status', '200'),
    (':status', '204'),
    (':status', '206'),
    (':status', '304'),
    (':status', '400'),
    (':status', '404'),
    (':status', '500'),
    ('accept-charset', ''),
    ('accept-encoding', 'gzip, deflate'),
    ('accept-language', ''),
    ('accept-ranges', ''),
    ('accept', ''),
    ('access-control-allow-origin', ''),
    ('age', ''),
    ('allow', ''),
    ('authorization', ''),
    ('cache-control', ''),
    ('content-disposition', ''),
    ('content-encoding', ''),
    ('content-language', ''),
    ('content-length', ''),
    ('content-location', ''),
    ('content-range', ''),
    ('content-type', ''),
    ('cookie', ''),
    ('date', ''),
    ('etag', ''),
    ('expect', ''),
    ('expires', ''),
    ('from', ''),
    ('host', ''),
    ('if-match', ''),
    ('if-modified-since', ''),
    ('if-none-match', ''),
    ('if-range', ''),
    ('if-unmodified-since', ''),
    ('last-modified', ''),
    ('link', ''),
    ('location', ''),
    ('max-forwards', ''),
    ('proxy-authenticate', ''),
    ('proxy-authorization', ''),
    ('range', ''),
    ('referer', ''),
    ('refresh', ''),
    ('retry-after', ''),
    ('server', ''),
    ('set-cookie', ''),
    ('strict-transport-security', ''),
    ('transfer-encoding', ''),
    ('user-agent', ''),
    ('vary', ''),
    ('via', ''),
    ('www-authenticate', ''),
]

HUFFMAN_CODES = {
    0x00: 0x1ff8, 0x01: 0x7fffd8, 0x02: 0xfffffe2, 0x03: 0xfffffe3,
    0x04: 0xfffffe4, 0x05: 0xfffffe5, 0x06: 0xfffffe6, 0x07: 0xfffffe7,
    0x08: 0xfffffe8, 0x09: 0xffffea, 0x0a: 0x3ffffffc, 0x0b: 0xfffffe9,
    0x0c: 0xfffffea, 0x0d: 0x3ffffffd, 0x0e: 0xfffffeb, 0x0f: 0xfffffec,
    0x10: 0xfffffed, 0x11: 0xfffffee, 0x12: 0xfffffef, 0x13: 0xffffff0,
    0x14: 0xffffff1, 0x15: 0xffffff2, 0x16: 0x3ffffffe, 0x17: 0xffffff3,
    0x18: 0xffffff4, 0x19: 0xffffff5, 0x1a: 0xffffff6, 0x1b: 0xffffff7,
    0x1c: 0xffffff8, 0x1d: 0xffffff9, 0x1e: 0xffffffa, 0x1f: 0xffffffb,
    0x20: 0x14, 0x21: 0x3f8, 0x22: 0x3f9, 0x23: 0xffa, 0x24: 0x1ff9,
    0x25: 0x15, 0x26: 0xf8, 0x27: 0x7fa, 0x28: 0x3fa, 0x29: 0x3fb,
    0x2a: 0xf9, 0x2b: 0x7fb, 0x2c: 0xfa, 0x2d: 0x16, 0x2e: 0x17,
    0x2f: 0x18, 0x30: 0x0, 0x31: 0x1, 0x32: 0x2, 0x33: 0x19,
    0x34: 0x1a, 0x35: 0x1b, 0x36: 0x1c, 0x37: 0x1d, 0x38: 0x1e,
    0x39: 0x1f, 0x3a: 0x5c, 0x3b: 0xfb, 0x3c: 0x7ffc, 0x3d: 0x20,
    0x3e: 0xffb, 0x3f: 0x3fc, 0x40: 0x1ffa, 0x41: 0x21, 0x42: 0x5d,
    0x43: 0x5e, 0x44: 0x5f, 0x45: 0x60, 0x46: 0x61, 0x47: 0x62,
    0x48: 0x63, 0x49: 0x64, 0x4a: 0x65, 0x4b: 0x66, 0x4c: 0x67,
    0x4d: 0x68, 0x4e: 0x69, 0x4f: 0x6a, 0x50: 0x6b, 0x51: 0x6c,
    0x52: 0x6d, 0x53: 0x6e, 0x54: 0x6f, 0x55: 0x70, 0x56: 0x71,
    0x57: 0x72, 0x58: 0xfc, 0x59: 0x73, 0x5a: 0xfd, 0x5b: 0x1ffb,
    0x5c: 0x7fff0, 0x5d: 0x1ffc, 0x5e: 0x3ffc, 0x5f: 0x22, 0x60: 0x74,
    0x61: 0x23, 0x62: 0x24, 0x63: 0x25, 0x64: 0x26, 0x65: 0x27,
    0x66: 0x28, 0x67: 0x29, 0x68: 0x2a, 0x69: 0x2b, 0x6a: 0x2c,
    0x6b: 0x2d, 0x6c: 0x2e, 0x6d: 0x2f, 0x6e: 0x30, 0x6f: 0x31,
    0x70: 0x32, 0x71: 0x33, 0x72: 0x34, 0x73: 0x35, 0x74: 0x36,
    0x75: 0x37, 0x76: 0x38, 0x77: 0x39, 0x78: 0x3a, 0x79: 0x3b,
    0x7a: 0x75, 0x7b: 0x76, 0x7c: 0xffc, 0x7d: 0x1ffd, 0x7e: 0x3ffd,
    0x7f: 0x1ffe, 0x80: 0xfffd, 0x81: 0x3fffe, 0x82: 0x1ffffe,
    0x83: 0x7fffe, 0x84: 0x7fff1, 0x85: 0x3ffef, 0x86: 0x1fff7,
    0x87: 0x1fff8, 0x88: 0x3ff9, 0x89: 0x3fffa, 0x8a: 0x1fff9,
    0x8b: 0x17fffe, 0x8c: 0xfff2, 0x8d: 0xfff3, 0x8e: 0xfff4,
    0x8f: 0xfff5, 0x90: 0xfff6, 0x91: 0xfff7, 0x92: 0xfff8,
    0x93: 0xfff9, 0x94: 0xfffa, 0x95: 0xfffb, 0x96: 0xfffc,
    0x97: 0xfffd, 0x98: 0xfffe, 0x99: 0xffff, 0x9a: 0x10000,
    0x9b: 0x3fffb, 0x9c: 0x1fffff, 0x9d: 0x7fffc, 0x9e: 0x7fffd,
    0x9f: 0xffff0, 0xa0: 0xffff1, 0xa1: 0xffff2, 0xa2: 0xffff3,
    0xa3: 0xffff4, 0xa4: 0xffff5, 0xa5: 0xffff6, 0xa6: 0xffff7,
    0xa7: 0xffff8, 0xa8: 0xffff9, 0xa9: 0xffffa, 0xaa: 0xffffb,
    0xab: 0xffffc, 0xac: 0xffffd, 0xad: 0xffffe, 0xae: 0x1ffff,
    0xaf: 0x7ffffe, 0xb0: 0x7fffff, 0xb1: 0x3fffffff, 0xb2: 0x7fff2,
    0xb3: 0x7fff3, 0xb4: 0x7fff4, 0xb5: 0x7fff5, 0xb6: 0x7fff6,
    0xb7: 0x7fff7, 0xb8: 0x7fff8, 0xb9: 0x7fff9, 0xba: 0x7fffa,
    0xbb: 0x7fffb, 0xbc: 0x7fffc, 0xbd: 0x7fffd, 0xbe: 0x7fffe,
    0xbf: 0x7ffff, 0xc0: 0xfff0, 0xc1: 0xfff1, 0xc2: 0x1ffe,
    0xc3: 0x7fff1, 0xc4: 0x7fff2, 0xc5: 0x7fff3, 0xc6: 0x7fff4,
    0xc7: 0x7fff5, 0xc8: 0x7fff6, 0xc9: 0x7fff7, 0xca: 0x7fff8,
    0xcb: 0x7fff9, 0xcc: 0x7fffa, 0xcd: 0x7fffb, 0xce: 0x7fffc,
    0xcf: 0x7fffd, 0xd0: 0x7fffe, 0xd1: 0x7ffff, 0xd2: 0x7ffff0,
    0xd3: 0x7ffff1, 0xd4: 0x7ffff2, 0xd5: 0x7ffff3, 0xd6: 0x7ffff4,
    0xd7: 0x7ffff5, 0xd8: 0x7ffff6, 0xd9: 0x7ffff7, 0xda: 0x7ffff8,
    0xdb: 0x7ffff9, 0xdc: 0x7ffffa, 0xdd: 0x7ffffb, 0xde: 0x7ffffc,
    0xdf: 0x7ffffd, 0xe0: 0x7ffffe, 0xe1: 0x3ffffc, 0xe2: 0x3ffffd,
    0xe3: 0x3ffffe, 0xe4: 0x3fffff, 0xe5: 0x7fffc0, 0xe6: 0x7fffc1,
    0xe7: 0x7fffc2, 0xe8: 0x7fffc3, 0xe9: 0x7fffc4, 0xea: 0x7fffc5,
    0xeb: 0x7fffc6, 0xec: 0x7fffc7, 0xed: 0x7fffc8, 0xee: 0x7fffc9,
    0xef: 0x7fffca, 0xf0: 0x7fffcb, 0xf1: 0x7fffcc, 0xf2: 0x7fffcd,
    0xf3: 0x7fffce, 0xf4: 0x7fffcf, 0xf5: 0x7fffd0, 0xf6: 0x7fffd1,
    0xf7: 0x7fffd2, 0xf8: 0x7fffd3, 0xf9: 0x7fffd4, 0xfa: 0x7fffd5,
    0xfb: 0x7fffd6, 0xfc: 0x7fffd7, 0xfd: 0x7fffd8, 0xfe: 0x7fffd9,
    0xff: 0x3ffdc,
}

HUFFMAN_CODE_LENGTHS = {
    0x00: 13, 0x01: 23, 0x02: 28, 0x03: 28, 0x04: 28, 0x05: 28,
    0x06: 28, 0x07: 28, 0x08: 28, 0x09: 24, 0x0a: 30, 0x0b: 28,
    0x0c: 28, 0x0d: 30, 0x0e: 28, 0x0f: 28, 0x10: 28, 0x11: 28,
    0x12: 28, 0x13: 28, 0x14: 28, 0x15: 28, 0x16: 30, 0x17: 28,
    0x18: 28, 0x19: 28, 0x1a: 28, 0x1b: 28, 0x1c: 28, 0x1d: 28,
    0x1e: 28, 0x1f: 28, 0x20: 6, 0x21: 10, 0x22: 10, 0x23: 12,
    0x24: 13, 0x25: 6, 0x26: 8, 0x27: 11, 0x28: 10, 0x29: 10,
    0x2a: 8, 0x2b: 11, 0x2c: 8, 0x2d: 6, 0x2e: 6, 0x2f: 6,
    0x30: 5, 0x31: 5, 0x32: 5, 0x33: 6, 0x34: 6, 0x35: 6,
    0x36: 6, 0x37: 6, 0x38: 6, 0x39: 6, 0x3a: 7, 0x3b: 8,
    0x3c: 15, 0x3d: 6, 0x3e: 12, 0x3f: 10, 0x40: 13, 0x41: 6, 0x42: 7, 0x43: 7, 0x44: 7, 0x45: 7, 0x46: 7, 0x47: 7,
    0x48: 7, 0x49: 7, 0x4a: 7, 0x4b: 7, 0x4c: 7, 0x4d: 7,
    0x4e: 7, 0x4f: 7, 0x50: 7, 0x51: 7, 0x52: 7, 0x53: 7,
    0x54: 7, 0x55: 7, 0x56: 7, 0x57: 7, 0x58: 8, 0x59: 7,
    0x5a: 8, 0x5b: 13, 0x5c: 19, 0x5d: 13, 0x5e: 14, 0x5f: 6,
    0x60: 7, 0x61: 6, 0x62: 6, 0x63: 6, 0x64: 6, 0x65: 6,
    0x66: 6, 0x67: 6, 0x68: 6, 0x69: 6, 0x6a: 6, 0x6b: 6,
    0x6c: 6, 0x6d: 6, 0x6e: 6, 0x6f: 6, 0x70: 6, 0x71: 6,
    0x72: 6, 0x73: 6, 0x74: 6, 0x75: 6, 0x76: 6, 0x77: 6,
    0x78: 6, 0x79: 6, 0x7a: 7, 0x7b: 7, 0x7c: 12, 0x7d: 13,
    0x7e: 14, 0x7f: 13, 0x80: 16, 0x81: 18, 0x82: 21, 0x83: 19,
    0x84: 19, 0x85: 18, 0x86: 21, 0x87: 21, 0x88: 14, 0x89: 18,
    0x8a: 21, 0x8b: 25, 0x8c: 16, 0x8d: 16, 0x8e: 16, 0x8f: 16,
    0x90: 16, 0x91: 16, 0x92: 16, 0x93: 16, 0x94: 16, 0x95: 16,
    0x96: 16, 0x97: 16, 0x98: 16, 0x99: 16, 0x9a: 17, 0x9b: 18,
    0x9c: 21, 0x9d: 19, 0x9e: 19, 0x9f: 20, 0xa0: 20, 0xa1: 20,
    0xa2: 20, 0xa3: 20, 0xa4: 20, 0xa5: 20, 0xa6: 20, 0xa7: 20,
    0xa8: 20, 0xa9: 20, 0xaa: 20, 0xab: 20, 0xac: 20, 0xad: 20,
    0xae: 21, 0xaf: 23, 0xb0: 23, 0xb1: 30, 0xb2: 19, 0xb3: 19,
    0xb4: 19, 0xb5: 19, 0xb6: 19, 0xb7: 19, 0xb8: 19, 0xb9: 19,
    0xba: 19, 0xbb: 19, 0xbc: 19, 0xbd: 19, 0xbe: 19, 0xbf: 19,
    0xc0: 16, 0xc1: 16, 0xc2: 13, 0xc3: 19, 0xc4: 19, 0xc5: 19,
    0xc6: 19, 0xc7: 19, 0xc8: 19, 0xc9: 19, 0xca: 19, 0xcb: 19,
    0xcc: 19, 0xcd: 19, 0xce: 19, 0xcf: 19, 0xd0: 19, 0xd1: 19,
    0xd2: 23, 0xd3: 23, 0xd4: 23, 0xd5: 23, 0xd6: 23, 0xd7: 23,
    0xd8: 23, 0xd9: 23, 0xda: 23, 0xdb: 23, 0xdc: 23, 0xdd: 23,
    0xde: 23, 0xdf: 23, 0xe0: 23, 0xe1: 22, 0xe2: 22, 0xe3: 22,
    0xe4: 22, 0xe5: 26, 0xe6: 26, 0xe7: 26, 0xe8: 26, 0xe9: 26,
    0xea: 26, 0xeb: 26, 0xec: 26, 0xed: 26, 0xee: 26, 0xef: 26,
    0xf0: 26, 0xf1: 26, 0xf2: 26, 0xf3: 26, 0xf4: 26, 0xf5: 26,
    0xf6: 26, 0xf7: 26, 0xf8: 26, 0xf9: 26, 0xfa: 26, 0xfb: 26,
    0xfc: 26, 0xfd: 26, 0xfe: 26, 0xff: 22,
}

HUFFMAN_DECODE_TABLE: Dict[Tuple[int, int], int] = {}
for byte, code in HUFFMAN_CODES.items():
    length = HUFFMAN_CODE_LENGTHS[byte]
    HUFFMAN_DECODE_TABLE[(code, length)] = byte


class HuffmanCodec:
    @staticmethod
    def encode(data: bytes) -> bytes:
        bit_buffer = 0
        bit_count = 0
        output = bytearray()

        for byte in data:
            code = HUFFMAN_CODES[byte]
            length = HUFFMAN_CODE_LENGTHS[byte]
            bit_buffer = (bit_buffer << length) | code
            bit_count += length

            while bit_count >= 8:
                bit_count -= 8
                output.append((bit_buffer >> bit_count) & 0xFF)

        if bit_count > 0:
            remaining = 8 - bit_count
            bit_buffer = (bit_buffer << remaining) | ((1 << remaining) - 1)
            output.append(bit_buffer & 0xFF)

        return bytes(output)

    @staticmethod
    def decode(data: bytes) -> bytes:
        bit_buffer = 0
        bit_count = 0

        for byte in data:
            bit_buffer = (bit_buffer << 8) | byte
            bit_count += 8

        n = bit_count
        dp = [None] * (n + 1)
        dp[0] = (0, [])

        for pos in range(n):
            if dp[pos] is None:
                continue

            current_chars, current_path = dp[pos]

            max_len = min(n - pos, 30)
            for length in range(max_len, 4, -1):
                shift = n - pos - length
                mask = (1 << length) - 1
                code = (bit_buffer >> shift) & mask

                if (code, length) in HUFFMAN_DECODE_TABLE:
                    symbol = HUFFMAN_DECODE_TABLE[(code, length)]

                    if symbol == 256:
                        remaining_after = n - (pos + length)
                        if remaining_after >= 0:
                            valid = False
                            if remaining_after == 0:
                                valid = True
                            else:
                                padding_mask = (1 << remaining_after) - 1
                                padding_shift = n - (pos + length) - remaining_after
                                padding = (bit_buffer >> padding_shift) & padding_mask
                                if padding == padding_mask:
                                    valid = True
                            if valid and dp[pos + length] is None:
                                dp[pos + length] = (current_chars + 1, current_path + [symbol])
                        continue

                    new_pos = pos + length
                    new_chars = current_chars + 1
                    new_path = current_path + [symbol]

                    if dp[new_pos] is None:
                        dp[new_pos] = (new_chars, new_path)
                    else:
                        existing_chars, _ = dp[new_pos]
                        if new_chars > existing_chars:
                            dp[new_pos] = (new_chars, new_path)

        best_pos = -1
        best_chars = -1
        best_bits = -1
        for pos in range(n, -1, -1):
            if dp[pos] is not None:
                remaining = n - pos
                valid = False
                if remaining == 0:
                    valid = True
                elif remaining < 5:
                    padding_mask = (1 << remaining) - 1
                    padding_shift = n - pos - remaining
                    padding = (bit_buffer >> padding_shift) & padding_mask
                    if padding == padding_mask:
                        valid = True

                if valid:
                    chars, _ = dp[pos]
                    if chars > best_chars:
                        best_pos = pos
                        best_chars = chars
                        best_bits = pos
                    elif chars == best_chars and pos < best_bits:
                        best_pos = pos
                        best_bits = pos

        if best_pos >= 0 and dp[best_pos] is not None:
            _, path = dp[best_pos]
            if path and path[-1] == 256:
                path = path[:-1]
            return bytes(path)

        return b''


class IntegerCodec:
    @staticmethod
    def encode(value: int, prefix_bits: int) -> bytes:
        if prefix_bits < 1 or prefix_bits > 8:
            raise ValueError("prefix_bits must be between 1 and 8")

        max_prefix = (1 << prefix_bits) - 1
        output = bytearray()

        if value < max_prefix:
            output.append(value)
            return bytes(output)

        output.append(max_prefix)
        value -= max_prefix

        while value >= 128:
            output.append((value & 0x7F) | 0x80)
            value >>= 7

        output.append(value)
        return bytes(output)

    @staticmethod
    def decode(data: bytes, prefix_bits: int) -> Tuple[int, int]:
        if prefix_bits < 1 or prefix_bits > 8:
            raise ValueError("prefix_bits must be between 1 and 8")

        if not data:
            raise ValueError("Empty data")

        max_prefix = (1 << prefix_bits) - 1
        value = data[0] & max_prefix

        if value < max_prefix:
            return value, 1

        index = 1
        multiplier = 1

        while True:
            if index >= len(data):
                raise ValueError("Truncated integer encoding")

            byte = data[index]
            index += 1
            value += (byte & 0x7F) * multiplier

            if not (byte & 0x80):
                break

            multiplier <<= 7
            if value > (1 << 32):
                raise ValueError("Integer too large")

        return value, index


class HeaderField:
    def __init__(self, name: str, value: str):
        self.name = name
        self.value = value

    def __eq__(self, other) -> bool:
        if not isinstance(other, HeaderField):
            return False
        return self.name == other.name and self.value == other.value

    def __hash__(self) -> int:
        return hash((self.name, self.value))

    def __repr__(self) -> str:
        return f"HeaderField(name='{self.name}', value='{self.value}')"

    def size(self) -> int:
        return 32 + len(self.name.encode('utf-8')) + len(self.value.encode('utf-8'))


class DynamicTable:
    def __init__(self, max_size: int = 4096):
        self._entries: List[HeaderField] = []
        self._max_size = max_size
        self._current_size = 0

    @property
    def max_size(self) -> int:
        return self._max_size

    @property
    def current_size(self) -> int:
        return self._current_size

    @property
    def length(self) -> int:
        return len(self._entries)

    def set_max_size(self, new_max: int) -> None:
        self._max_size = new_max
        self._evict()

    def _evict(self) -> None:
        while self._current_size > self._max_size and self._entries:
            evicted = self._entries.pop()
            self._current_size -= evicted.size()

    def add(self, field: HeaderField) -> None:
        entry_size = field.size()
        if entry_size > self._max_size:
            self.clear()
            return

        self._entries.insert(0, field)
        self._current_size += entry_size
        self._evict()

    def get(self, index: int) -> Optional[HeaderField]:
        static_length = len(STATIC_TABLE)
        if index < static_length:
            name, value = STATIC_TABLE[index]
            return HeaderField(name, value) if name else None

        dynamic_index = index - static_length
        if 0 <= dynamic_index < len(self._entries):
            return self._entries[dynamic_index]

        return None

    def find(self, name: str, value: Optional[str] = None) -> Optional[int]:
        for i, (n, v) in enumerate(STATIC_TABLE[1:], start=1):
            if n == name:
                if value is None or v == value:
                    return i

        for i, field in enumerate(self._entries):
            if field.name == name:
                if value is None or field.value == value:
                    return len(STATIC_TABLE) + i

        return None

    def clear(self) -> None:
        self._entries.clear()
        self._current_size = 0


class HPACKEncoder:
    def __init__(self, max_dynamic_table_size: int = 4096, use_huffman: bool = False):
        self.dynamic_table = DynamicTable(max_dynamic_table_size)
        self._use_huffman = use_huffman

    def set_max_dynamic_table_size(self, size: int) -> None:
        self.dynamic_table.set_max_size(size)

    def set_use_huffman(self, use_huffman: bool) -> None:
        self._use_huffman = use_huffman

    def encode(self, headers: List[Tuple[str, str]]) -> bytes:
        output = bytearray()

        for name, value in headers:
            field = HeaderField(name, value)
            encoded = self._encode_header_field(field)
            output.extend(encoded)

        return bytes(output)

    def _encode_header_field(self, field: HeaderField) -> bytes:
        name_lower = field.name.lower()
        index = self.dynamic_table.find(name_lower, field.value)

        if index is not None:
            return self._encode_indexed(index)

        name_index = self.dynamic_table.find(name_lower)

        if name_index is not None:
            self.dynamic_table.add(field)
            return self._encode_literal_with_indexing(
                name_index, field.value, use_huffman=self._use_huffman)

        self.dynamic_table.add(field)
        return self._encode_literal_new_name(
            name_lower, field.value, use_huffman=self._use_huffman)

    def _encode_indexed(self, index: int) -> bytes:
        encoded = IntegerCodec.encode(index, 7)
        return bytes([encoded[0] | 0x80]) + encoded[1:]

    def _encode_literal_with_indexing(
            self, name_index: int, value: str,
            use_huffman: bool = True) -> bytes:
        output = bytearray()
        name_encoded = IntegerCodec.encode(name_index, 6)
        output.append(name_encoded[0] | 0x40)
        output.extend(name_encoded[1:])

        value_bytes = value.encode('utf-8')
        if use_huffman:
            encoded = HuffmanCodec.encode(value_bytes)
            length_encoded = IntegerCodec.encode(len(encoded), 7)
            length_list = list(length_encoded)
            length_list[0] |= 0x80
            output.extend(bytes(length_list))
            output.extend(encoded)
        else:
            output.extend(IntegerCodec.encode(len(value_bytes), 7))
            output.extend(value_bytes)

        return bytes(output)

    def _encode_literal_new_name(
            self, name: str, value: str,
            use_huffman: bool = True) -> bytes:
        output = bytearray([0x40])

        name_bytes = name.encode('utf-8')
        if use_huffman:
            encoded = HuffmanCodec.encode(name_bytes)
            length_encoded = IntegerCodec.encode(len(encoded), 7)
            length_list = list(length_encoded)
            length_list[0] |= 0x80
            output.extend(bytes(length_list))
            output.extend(encoded)
        else:
            output.extend(IntegerCodec.encode(len(name_bytes), 7))
            output.extend(name_bytes)

        value_bytes = value.encode('utf-8')
        if use_huffman:
            encoded = HuffmanCodec.encode(value_bytes)
            length_encoded = IntegerCodec.encode(len(encoded), 7)
            length_list = list(length_encoded)
            length_list[0] |= 0x80
            output.extend(bytes(length_list))
            output.extend(encoded)
        else:
            output.extend(IntegerCodec.encode(len(value_bytes), 7))
            output.extend(value_bytes)

        return bytes(output)


class HPACKDecoder:
    def __init__(self, max_dynamic_table_size: int = 4096,
                 max_header_list_size: Optional[int] = None):
        self.dynamic_table = DynamicTable(max_dynamic_table_size)
        self._max_header_list_size = max_header_list_size

    def set_max_dynamic_table_size(self, size: int) -> None:
        self.dynamic_table.set_max_size(size)

    def decode(self, data: bytes) -> List[Tuple[str, str]]:
        headers = []
        index = 0
        total_size = 0

        while index < len(data):
            byte = data[index]
            consumed = 0
            header: Optional[Tuple[str, str]] = None

            if byte & 0x80:
                header, consumed = self._decode_indexed(data[index:])
            elif byte & 0x40:
                header, consumed = self._decode_literal_with_indexing(
                    data[index:])
            elif byte & 0x20:
                consumed = self._decode_dynamic_table_size_update(
                    data[index:])
            else:
                header, consumed = self._decode_literal_without_indexing(
                    data[index:])

            if header is not None:
                header_size = 32 + len(header[0].encode(
                    'utf-8')) + len(header[1].encode('utf-8'))
                total_size += header_size

                if (self._max_header_list_size and
                        total_size > self._max_header_list_size):
                    raise ValueError(
                        "Header list size exceeds maximum allowed")

                headers.append(header)

            index += consumed

        return headers

    def _decode_indexed(self, data: bytes) -> Tuple[Tuple[str, str], int]:
        index, consumed = IntegerCodec.decode(data, 7)
        field = self.dynamic_table.get(index)
        if field is None:
            raise ValueError(f"Invalid indexed header index: {index}")
        return (field.name, field.value), consumed

    def _decode_literal_with_indexing(
            self, data: bytes) -> Tuple[Tuple[str, str], int]:
        name_index, consumed = IntegerCodec.decode(data, 6)
        total_consumed = consumed

        if name_index == 0:
            name, consumed = self._decode_string_literal(data[total_consumed:])
            total_consumed += consumed
        else:
            field = self.dynamic_table.get(name_index)
            if field is None:
                raise ValueError(
                    f"Invalid literal header name index: {name_index}")
            name = field.name

        value, consumed = self._decode_string_literal(data[total_consumed:])
        total_consumed += consumed

        self.dynamic_table.add(HeaderField(name, value))

        return (name, value), total_consumed

    def _decode_literal_without_indexing(
            self, data: bytes) -> Tuple[Tuple[str, str], int]:
        name_index, consumed = IntegerCodec.decode(data, 4)
        total_consumed = consumed

        if name_index == 0:
            name, consumed = self._decode_string_literal(data[total_consumed:])
            total_consumed += consumed
        else:
            field = self.dynamic_table.get(name_index)
            if field is None:
                raise ValueError(
                    f"Invalid literal header name index: {name_index}")
            name = field.name

        value, consumed = self._decode_string_literal(data[total_consumed:])
        total_consumed += consumed

        return (name, value), total_consumed

    def _decode_dynamic_table_size_update(self, data: bytes) -> int:
        new_size, consumed = IntegerCodec.decode(data, 5)
        self.dynamic_table.set_max_size(new_size)
        return consumed

    def _decode_string_literal(self, data: bytes) -> Tuple[str, int]:
        is_huffman = (data[0] & 0x80) != 0
        length, consumed = IntegerCodec.decode(data, 7)
        total_consumed = consumed

        string_data = data[total_consumed:total_consumed + length]
        total_consumed += length

        if is_huffman:
            decoded = HuffmanCodec.decode(string_data)
        else:
            decoded = string_data

        return decoded.decode('utf-8'), total_consumed
