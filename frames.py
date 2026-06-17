import struct
from typing import Optional, Tuple, List, Dict
from constants import (
    FrameType, FrameFlag, ErrorCode, SettingType,
    FRAME_HEADER_LEN, MAX_MAX_FRAME_SIZE
)


class Frame:
    def __init__(self, frame_type: FrameType, flags: int = 0,
                 stream_id: int = 0, payload: bytes = b''):
        self.type = frame_type
        self.flags = flags
        self.stream_id = stream_id
        self.payload = payload

    @property
    def length(self) -> int:
        return len(self.payload)

    def has_flag(self, flag: FrameFlag) -> bool:
        return (self.flags & flag) == flag

    def set_flag(self, flag: FrameFlag) -> None:
        self.flags |= flag

    def clear_flag(self, flag: FrameFlag) -> None:
        self.flags &= ~flag

    def __repr__(self) -> str:
        return (f"Frame(type={self.type.name}, flags={self.flags:#x}, "
                f"stream_id={self.stream_id}, length={self.length})")


class FrameCodec:
    @staticmethod
    def encode(frame: Frame, max_frame_size: int = MAX_MAX_FRAME_SIZE) -> bytes:
        if frame.length > max_frame_size:
            raise ValueError(
                f"Frame size {frame.length} exceeds max {max_frame_size}")

        header = struct.pack(
            ">HBBBI",
            frame.length >> 8,
            frame.length & 0xFF,
            frame.type,
            frame.flags,
            frame.stream_id & 0x7FFFFFFF
        )
        return header + frame.payload

    @staticmethod
    def decode_header(data: bytes) -> Tuple[int, FrameType, int, int]:
        if len(data) < FRAME_HEADER_LEN:
            raise ValueError("Insufficient data for frame header")

        high_len, low_len, frame_type, flags, stream_id = struct.unpack(">HBBBI", data[:9])
        length = (high_len << 8) | low_len
        stream_id = stream_id & 0x7FFFFFFF

        return length, FrameType(frame_type), flags, stream_id

    @staticmethod
    def decode(data: bytes) -> Tuple[Frame, int]:
        if len(data) < FRAME_HEADER_LEN:
            raise ValueError("Insufficient data for frame header")

        length, frame_type, flags, stream_id = FrameCodec.decode_header(data)
        total_length = FRAME_HEADER_LEN + length

        if len(data) < total_length:
            raise ValueError(
                f"Insufficient data: need {total_length}, have {len(data)}")

        payload = data[FRAME_HEADER_LEN:total_length]
        return Frame(frame_type, flags, stream_id, payload), total_length

    @staticmethod
    def decode_all(data: bytes) -> Tuple[List[Frame], bytes]:
        frames = []
        offset = 0

        while len(data) - offset >= FRAME_HEADER_LEN:
            try:
                frame, consumed = FrameCodec.decode(data[offset:])
                frames.append(frame)
                offset += consumed
            except ValueError:
                break

        return frames, data[offset:]


class DataFrame:
    @staticmethod
    def create(data: bytes, stream_id: int,
               end_stream: bool = False,
               padding: Optional[bytes] = None) -> Frame:
        flags = 0
        payload = b''

        if padding is not None:
            flags |= FrameFlag.PADDED
            pad_len = len(padding)
            payload = bytes([pad_len]) + data + padding
        else:
            payload = data

        if end_stream:
            flags |= FrameFlag.END_STREAM

        return Frame(FrameType.DATA, flags, stream_id, payload)

    @staticmethod
    def parse(frame: Frame) -> Tuple[bytes, Optional[bytes]]:
        if frame.type != FrameType.DATA:
            raise ValueError("Not a DATA frame")

        payload = frame.payload
        padding = None
        data = payload

        if frame.has_flag(FrameFlag.PADDED):
            pad_len = payload[0]
            if pad_len > 0:
                padding = payload[-pad_len:]
            data = payload[1:-pad_len] if pad_len > 0 else payload[1:]

        return data, padding


class HeadersFrame:
    @staticmethod
    def create(header_block_fragment: bytes, stream_id: int,
               end_stream: bool = False,
               end_headers: bool = True,
               padding: Optional[bytes] = None,
               exclusive: bool = False,
               stream_dependency: int = 0,
               weight: int = 16) -> Frame:
        flags = 0
        payload = b''

        has_priority = (exclusive or stream_dependency != 0 or weight != 16)

        if padding is not None:
            flags |= FrameFlag.PADDED
        if has_priority:
            flags |= FrameFlag.PRIORITY_FLAG
        if end_stream:
            flags |= FrameFlag.END_STREAM
        if end_headers:
            flags |= FrameFlag.END_HEADERS

        if padding is not None:
            pad_len = len(padding)
            payload += bytes([pad_len])

        if has_priority:
            dep = stream_dependency & 0x7FFFFFFF
            if exclusive:
                dep |= 0x80000000
            payload += struct.pack(">IB", dep, weight - 1)

        payload += header_block_fragment

        if padding is not None:
            payload += padding

        return Frame(FrameType.HEADERS, flags, stream_id, payload)

    @staticmethod
    def parse(frame: Frame) -> Dict:
        if frame.type != FrameType.HEADERS:
            raise ValueError("Not a HEADERS frame")

        result = {
            'header_block_fragment': b'',
            'exclusive': False,
            'stream_dependency': 0,
            'weight': 16,
            'padding': None
        }

        payload = frame.payload
        offset = 0

        if frame.has_flag(FrameFlag.PADDED):
            pad_len = payload[0]
            offset += 1
            if pad_len > 0:
                result['padding'] = payload[-pad_len:]

        if frame.has_flag(FrameFlag.PRIORITY_FLAG):
            dep_data = struct.unpack(">I", payload[offset:offset + 4])[0]
            result['exclusive'] = (dep_data & 0x80000000) != 0
            result['stream_dependency'] = dep_data & 0x7FFFFFFF
            result['weight'] = payload[offset + 4] + 1
            offset += 5

        if frame.has_flag(FrameFlag.PADDED) and result['padding']:
            result['header_block_fragment'] = payload[offset:-len(result['padding'])]
        else:
            result['header_block_fragment'] = payload[offset:]

        return result


class PriorityFrame:
    @staticmethod
    def create(stream_id: int, exclusive: bool,
               stream_dependency: int, weight: int) -> Frame:
        dep = stream_dependency & 0x7FFFFFFF
        if exclusive:
            dep |= 0x80000000
        payload = struct.pack(">IB", dep, weight - 1)
        return Frame(FrameType.PRIORITY, 0, stream_id, payload)

    @staticmethod
    def parse(frame: Frame) -> Tuple[bool, int, int]:
        if frame.type != FrameType.PRIORITY:
            raise ValueError("Not a PRIORITY frame")
        dep_data = struct.unpack(">I", frame.payload[:4])[0]
        exclusive = (dep_data & 0x80000000) != 0
        stream_dependency = dep_data & 0x7FFFFFFF
        weight = frame.payload[4] + 1
        return exclusive, stream_dependency, weight


class RstStreamFrame:
    @staticmethod
    def create(stream_id: int, error_code: ErrorCode) -> Frame:
        payload = struct.pack(">I", error_code)
        return Frame(FrameType.RST_STREAM, 0, stream_id, payload)

    @staticmethod
    def parse(frame: Frame) -> ErrorCode:
        if frame.type != FrameType.RST_STREAM:
            raise ValueError("Not a RST_STREAM frame")
        return ErrorCode(struct.unpack(">I", frame.payload)[0])


class SettingsFrame:
    @staticmethod
    def create(settings: Dict[SettingType, int],
               ack: bool = False) -> Frame:
        flags = FrameFlag.ACK if ack else 0
        payload = b''
        for setting_id, value in settings.items():
            payload += struct.pack(">HI", setting_id, value)
        return Frame(FrameType.SETTINGS, flags, 0, payload)

    @staticmethod
    def parse(frame: Frame) -> Dict[SettingType, int]:
        if frame.type != FrameType.SETTINGS:
            raise ValueError("Not a SETTINGS frame")
        settings = {}
        payload = frame.payload
        for i in range(0, len(payload), 6):
            setting_id, value = struct.unpack(">HI", payload[i:i + 6])
            try:
                settings[SettingType(setting_id)] = value
            except ValueError:
                pass
        return settings

    @staticmethod
    def create_ack() -> Frame:
        return SettingsFrame.create({}, ack=True)


class PushPromiseFrame:
    @staticmethod
    def create(stream_id: int, promised_stream_id: int,
               header_block_fragment: bytes,
               end_headers: bool = True,
               padding: Optional[bytes] = None) -> Frame:
        flags = 0
        payload = b''

        if padding is not None:
            flags |= FrameFlag.PADDED
        if end_headers:
            flags |= FrameFlag.END_HEADERS

        if padding is not None:
            pad_len = len(padding)
            payload += bytes([pad_len])

        payload += struct.pack(">I", promised_stream_id & 0x7FFFFFFF)
        payload += header_block_fragment

        if padding is not None:
            payload += padding

        return Frame(FrameType.PUSH_PROMISE, flags, stream_id, payload)

    @staticmethod
    def parse(frame: Frame) -> Dict:
        if frame.type != FrameType.PUSH_PROMISE:
            raise ValueError("Not a PUSH_PROMISE frame")

        result = {
            'promised_stream_id': 0,
            'header_block_fragment': b'',
            'padding': None
        }

        payload = frame.payload
        offset = 0

        if frame.has_flag(FrameFlag.PADDED):
            pad_len = payload[0]
            offset += 1
            if pad_len > 0:
                result['padding'] = payload[-pad_len:]

        result['promised_stream_id'] = struct.unpack(
            ">I", payload[offset:offset + 4])[0] & 0x7FFFFFFF
        offset += 4

        if frame.has_flag(FrameFlag.PADDED) and result['padding']:
            result['header_block_fragment'] = payload[offset:-len(result['padding'])]
        else:
            result['header_block_fragment'] = payload[offset:]

        return result


class PingFrame:
    @staticmethod
    def create(opaque_data: bytes = b'\x00' * 8,
               ack: bool = False) -> Frame:
        if len(opaque_data) != 8:
            raise ValueError("Opaque data must be 8 bytes")
        flags = FrameFlag.ACK if ack else 0
        return Frame(FrameType.PING, flags, 0, opaque_data)

    @staticmethod
    def parse(frame: Frame) -> bytes:
        if frame.type != FrameType.PING:
            raise ValueError("Not a PING frame")
        return frame.payload

    @staticmethod
    def create_ack(opaque_data: bytes) -> Frame:
        return PingFrame.create(opaque_data, ack=True)


class GoawayFrame:
    @staticmethod
    def create(last_stream_id: int, error_code: ErrorCode,
               debug_data: bytes = b'') -> Frame:
        payload = struct.pack(">II", last_stream_id & 0x7FFFFFFF, error_code)
        payload += debug_data
        return Frame(FrameType.GOAWAY, 0, 0, payload)

    @staticmethod
    def parse(frame: Frame) -> Tuple[int, ErrorCode, bytes]:
        if frame.type != FrameType.GOAWAY:
            raise ValueError("Not a GOAWAY frame")
        last_stream_id = struct.unpack(">I", frame.payload[:4])[0] & 0x7FFFFFFF
        error_code = ErrorCode(struct.unpack(">I", frame.payload[4:8])[0])
        debug_data = frame.payload[8:]
        return last_stream_id, error_code, debug_data


class WindowUpdateFrame:
    @staticmethod
    def create(window_size_increment: int, stream_id: int = 0) -> Frame:
        if window_size_increment <= 0 or window_size_increment > 0x7FFFFFFF:
            raise ValueError(
                f"Invalid window increment: {window_size_increment}")
        payload = struct.pack(">I", window_size_increment & 0x7FFFFFFF)
        return Frame(FrameType.WINDOW_UPDATE, 0, stream_id, payload)

    @staticmethod
    def parse(frame: Frame) -> int:
        if frame.type != FrameType.WINDOW_UPDATE:
            raise ValueError("Not a WINDOW_UPDATE frame")
        return struct.unpack(">I", frame.payload)[0] & 0x7FFFFFFF


class ContinuationFrame:
    @staticmethod
    def create(header_block_fragment: bytes, stream_id: int,
               end_headers: bool = True) -> Frame:
        flags = FrameFlag.END_HEADERS if end_headers else 0
        return Frame(FrameType.CONTINUATION, flags, stream_id,
                     header_block_fragment)

    @staticmethod
    def parse(frame: Frame) -> bytes:
        if frame.type != FrameType.CONTINUATION:
            raise ValueError("Not a CONTINUATION frame")
        return frame.payload
