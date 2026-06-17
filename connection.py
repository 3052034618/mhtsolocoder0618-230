import threading
from typing import Optional, List, Dict, Tuple, Callable
from collections import deque

from constants import (
    HTTP2_PREFACE, HTTP2_PREFACE_LEN,
    FrameType, FrameFlag, ErrorCode, SettingType,
    DEFAULT_INITIAL_WINDOW_SIZE, DEFAULT_MAX_FRAME_SIZE,
    FRAME_HEADER_LEN, MAX_MAX_FRAME_SIZE
)
from frames import (
    Frame, FrameCodec,
    DataFrame, HeadersFrame, PriorityFrame,
    RstStreamFrame, SettingsFrame, PushPromiseFrame,
    PingFrame, GoawayFrame, WindowUpdateFrame, ContinuationFrame
)
from hpack import HPACKEncoder, HPACKDecoder
from streams import StreamManager, Stream, StreamState, StreamStateError
from flow_control import FlowController, FlowControlError


class ConnectionError(Exception):
    pass


class ConnectionState:
    IDLE = 'idle'
    CONNECTING = 'connecting'
    CONNECTED = 'connected'
    CLOSING = 'closing'
    CLOSED = 'closed'


class HTTP2Connection:
    def __init__(self, is_client: bool = True):
        self.is_client = is_client
        self.state = ConnectionState.IDLE

        self.stream_manager = StreamManager(is_client=is_client)
        self.flow_controller = FlowController(is_client=is_client)
        self.hpack_encoder = HPACKEncoder()
        self.hpack_decoder = HPACKDecoder()

        self._local_settings: Dict[SettingType, int] = {
            SettingType.HEADER_TABLE_SIZE: 4096,
            SettingType.ENABLE_PUSH: 1 if is_client else 0,
            SettingType.INITIAL_WINDOW_SIZE: DEFAULT_INITIAL_WINDOW_SIZE,
            SettingType.MAX_FRAME_SIZE: DEFAULT_MAX_FRAME_SIZE,
        }

        self._remote_settings: Dict[SettingType, int] = {
            SettingType.HEADER_TABLE_SIZE: 4096,
            SettingType.ENABLE_PUSH: 1 if not is_client else 0,
            SettingType.INITIAL_WINDOW_SIZE: DEFAULT_INITIAL_WINDOW_SIZE,
            SettingType.MAX_FRAME_SIZE: DEFAULT_MAX_FRAME_SIZE,
        }

        self._pending_settings_ack = False
        self._last_stream_id = 0
        self._goaway_sent = False
        self._goaway_received = False
        self._goaway_last_stream_id = 0

        self._read_buffer = bytearray()
        self._send_queue = deque()

        self._header_buffer: Dict[int, bytes] = {}
        self._continuation_expected: Optional[int] = None

        self._lock = threading.RLock()
        self._write_lock = threading.RLock()

        self.on_frame_sent: Optional[Callable[[Frame], None]] = None
        self.on_frame_received: Optional[Callable[[Frame], None]] = None
        self.on_stream_created: Optional[Callable[[Stream], None]] = None
        self.on_stream_closed: Optional[Callable[[Stream, Optional[ErrorCode]], None]] = None
        self.on_connection_error: Optional[Callable[[ErrorCode, str], None]] = None
        self.on_response: Optional[Callable[[int, List[Tuple[str, str]], bytes], None]] = None

    def connect(self) -> bytes:
        with self._lock:
            if self.state != ConnectionState.IDLE:
                raise ConnectionError("Connection already initialized")

            self.state = ConnectionState.CONNECTING
            preface = HTTP2_PREFACE if self.is_client else b''

            settings_frame = SettingsFrame.create(self._local_settings)
            encoded = FrameCodec.encode(settings_frame)

            self.state = ConnectionState.CONNECTED
            self._pending_settings_ack = True

            return preface + encoded

    def receive_data(self, data: bytes) -> List[Frame]:
        with self._lock:
            if not self.is_client and self.state == ConnectionState.IDLE:
                if len(data) >= HTTP2_PREFACE_LEN:
                    if data[:HTTP2_PREFACE_LEN] == HTTP2_PREFACE:
                        data = data[HTTP2_PREFACE_LEN:]
                        self.state = ConnectionState.CONNECTED
                        settings_frame = SettingsFrame.create(self._local_settings)
                        self._queue_frame(settings_frame)
                        self._pending_settings_ack = True
                    else:
                        raise ConnectionError("Invalid HTTP/2 preface")
                else:
                    return []

            self._read_buffer.extend(data)
            processed_frames = []

            while True:
                if len(self._read_buffer) < FRAME_HEADER_LEN:
                    break

                try:
                    length, frame_type, flags, stream_id = FrameCodec.decode_header(
                        bytes(self._read_buffer))

                    total_length = FRAME_HEADER_LEN + length
                    if len(self._read_buffer) < total_length:
                        break

                    frame_data = bytes(self._read_buffer[:total_length])
                    frame, _ = FrameCodec.decode(frame_data)
                    self._read_buffer = self._read_buffer[total_length:]

                    self._handle_frame(frame)
                    processed_frames.append(frame)

                    if self.on_frame_received:
                        self.on_frame_received(frame)

                except Exception as e:
                    self._connection_error(ErrorCode.PROTOCOL_ERROR, str(e))
                    break

            return processed_frames

    def _handle_frame(self, frame: Frame) -> None:
        if self._continuation_expected is not None:
            if frame.type != FrameType.CONTINUATION or \
               frame.stream_id != self._continuation_expected:
                self._connection_error(
                    ErrorCode.PROTOCOL_ERROR,
                    "Expected CONTINUATION frame")
                return

        if frame.type == FrameType.SETTINGS:
            self._handle_settings(frame)
        elif frame.type == FrameType.WINDOW_UPDATE:
            self._handle_window_update(frame)
        elif frame.type == FrameType.PING:
            self._handle_ping(frame)
        elif frame.type == FrameType.GOAWAY:
            self._handle_goaway(frame)
        elif frame.type == FrameType.RST_STREAM:
            self._handle_rst_stream(frame)
        elif frame.type == FrameType.PRIORITY:
            self._handle_priority(frame)
        elif frame.type in (FrameType.HEADERS, FrameType.CONTINUATION):
            self._handle_headers(frame)
        elif frame.type == FrameType.DATA:
            self._handle_data(frame)
        elif frame.type == FrameType.PUSH_PROMISE:
            self._handle_push_promise(frame)

        if self._continuation_expected is None:
            self._process_complete_headers(frame.stream_id, frame)

    def _handle_settings(self, frame: Frame) -> None:
        if frame.stream_id != 0:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR, "SETTINGS frame must be on stream 0")
            return

        if frame.has_flag(FrameFlag.ACK):
            if frame.length != 0:
                self._connection_error(
                    ErrorCode.FRAME_SIZE_ERROR,
                    "SETTINGS ACK must have empty payload")
                return
            self._pending_settings_ack = False
            return

        settings = SettingsFrame.parse(frame)
        for setting_id, value in settings.items():
            if setting_id == SettingType.HEADER_TABLE_SIZE:
                self._remote_settings[setting_id] = value
                self.hpack_encoder.set_max_dynamic_table_size(value)
            elif setting_id == SettingType.ENABLE_PUSH:
                if value not in (0, 1):
                    self._connection_error(
                        ErrorCode.PROTOCOL_ERROR,
                        f"Invalid ENABLE_PUSH value: {value}")
                    return
                self._remote_settings[setting_id] = value
            elif setting_id == SettingType.MAX_CONCURRENT_STREAMS:
                self._remote_settings[setting_id] = value
                self.stream_manager.set_max_concurrent_streams(value)
            elif setting_id == SettingType.INITIAL_WINDOW_SIZE:
                if value > 0x7FFFFFFF:
                    self._connection_error(
                        ErrorCode.FLOW_CONTROL_ERROR,
                        f"Invalid INITIAL_WINDOW_SIZE: {value}")
                    return
                self._remote_settings[setting_id] = value
                self.flow_controller.set_initial_window_size(value)
            elif setting_id == SettingType.MAX_FRAME_SIZE:
                if value < DEFAULT_MAX_FRAME_SIZE or value > MAX_MAX_FRAME_SIZE:
                    self._connection_error(
                        ErrorCode.PROTOCOL_ERROR,
                        f"Invalid MAX_FRAME_SIZE: {value}")
                    return
                self._remote_settings[setting_id] = value
            elif setting_id == SettingType.MAX_HEADER_LIST_SIZE:
                self._remote_settings[setting_id] = value
                self.hpack_decoder._max_header_list_size = value

        ack_frame = SettingsFrame.create_ack()
        self._queue_frame(ack_frame)

    def _handle_window_update(self, frame: Frame) -> None:
        if frame.length != 4:
            self._connection_error(
                ErrorCode.FRAME_SIZE_ERROR,
                "WINDOW_UPDATE frame must be 4 bytes")
            return

        try:
            self.flow_controller.on_window_update_received(frame)
        except FlowControlError as e:
            if frame.stream_id == 0:
                self._connection_error(
                    ErrorCode.FLOW_CONTROL_ERROR, str(e))
            else:
                self._stream_error(frame.stream_id, ErrorCode.FLOW_CONTROL_ERROR)

    def _handle_ping(self, frame: Frame) -> None:
        if frame.stream_id != 0:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR, "PING frame must be on stream 0")
            return

        if frame.length != 8:
            self._connection_error(
                ErrorCode.FRAME_SIZE_ERROR,
                "PING frame must be 8 bytes")
            return

        if not frame.has_flag(FrameFlag.ACK):
            opaque_data = PingFrame.parse(frame)
            ack_frame = PingFrame.create_ack(opaque_data)
            self._queue_frame(ack_frame)

    def _handle_goaway(self, frame: Frame) -> None:
        if frame.stream_id != 0:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR, "GOAWAY frame must be on stream 0")
            return

        last_stream_id, error_code, debug_data = GoawayFrame.parse(frame)
        self._goaway_received = True
        self._goaway_last_stream_id = last_stream_id

        if self.state != ConnectionState.CLOSING:
            self.state = ConnectionState.CLOSING

        for stream in self.stream_manager.get_all_streams():
            if stream.stream_id > last_stream_id:
                if not stream.is_closed:
                    self._stream_error(
                        stream.stream_id, ErrorCode.REFUSED_STREAM)

        if self._goaway_sent:
            self.state = ConnectionState.CLOSED

    def _handle_rst_stream(self, frame: Frame) -> None:
        if frame.length != 4:
            self._connection_error(
                ErrorCode.FRAME_SIZE_ERROR,
                "RST_STREAM frame must be 4 bytes")
            return

        error_code = RstStreamFrame.parse(frame)
        stream = self.stream_manager.get_stream(frame.stream_id)

        if stream and not stream.is_closed:
            stream.reset(error_code)
            self.flow_controller.remove_stream(frame.stream_id)

            if self.on_stream_closed:
                self.on_stream_closed(stream, error_code)

        if frame.stream_id in self._header_buffer:
            del self._header_buffer[frame.stream_id]

    def _handle_priority(self, frame: Frame) -> None:
        if frame.length != 5:
            self._connection_error(
                ErrorCode.FRAME_SIZE_ERROR,
                "PRIORITY frame must be 5 bytes")
            return

        exclusive, stream_dependency, weight = PriorityFrame.parse(frame)

        if stream_dependency == frame.stream_id:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR,
                "Stream cannot depend on itself")
            return

        self.stream_manager.update_priority(
            frame.stream_id, exclusive, stream_dependency, weight)

    def _handle_headers(self, frame: Frame) -> None:
        is_headers = frame.type == FrameType.HEADERS
        is_end_headers = frame.has_flag(FrameFlag.END_HEADERS)

        if is_headers:
            headers_info = HeadersFrame.parse(frame)
            header_data = headers_info['header_block_fragment']

            if frame.stream_id != 0:
                is_new_stream = frame.stream_id not in self.stream_manager.streams
                stream = self.stream_manager.get_or_create_stream(frame.stream_id)
                self.flow_controller.init_stream(frame.stream_id)

                if is_new_stream:
                    if frame.stream_id > self._last_stream_id:
                        self._last_stream_id = frame.stream_id
                    if self.on_stream_created:
                        self.on_stream_created(stream)

                try:
                    stream.transition_on_recv(frame.type, frame.flags)
                except StreamStateError as e:
                    self._stream_error(frame.stream_id, ErrorCode.STREAM_CLOSED)
                    return

                if headers_info['stream_dependency'] != 0 or \
                   headers_info['weight'] != 16:
                    self.stream_manager.update_priority(
                        frame.stream_id,
                        headers_info['exclusive'],
                        headers_info['stream_dependency'],
                        headers_info['weight']
                    )

            self._header_buffer[frame.stream_id] = header_data

            if not is_end_headers:
                self._continuation_expected = frame.stream_id
            else:
                self._continuation_expected = None
        else:
            header_data = ContinuationFrame.parse(frame)

            if frame.stream_id in self._header_buffer:
                self._header_buffer[frame.stream_id] += header_data

            if is_end_headers:
                self._continuation_expected = None

    def _handle_data(self, frame: Frame) -> None:
        if frame.stream_id == 0:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR,
                "DATA frame must not be on stream 0")
            return

        stream = self.stream_manager.get_stream(frame.stream_id)
        if stream is None:
            self._stream_error(frame.stream_id, ErrorCode.PROTOCOL_ERROR)
            return

        if not stream.can_receive:
            self._stream_error(frame.stream_id, ErrorCode.STREAM_CLOSED)
            return

        try:
            stream.transition_on_recv(frame.type, frame.flags)
        except StreamStateError:
            self._stream_error(frame.stream_id, ErrorCode.STREAM_CLOSED)
            return

        try:
            self.flow_controller.on_data_received(frame)
        except FlowControlError:
            self._stream_error(frame.stream_id, ErrorCode.FLOW_CONTROL_ERROR)
            return

        data, _ = DataFrame.parse(frame)
        stream.add_body_data(data, is_response=self.is_client)

        if frame.has_flag(FrameFlag.END_STREAM):
            if stream.headers_complete and not stream.response_headers_complete and self.is_client:
                pass
            elif stream.response_headers_complete and self.is_client:
                if self.on_response:
                    self.on_response(
                        stream.stream_id,
                        stream.get_response_headers(),
                        stream.get_response_body()
                    )
            elif stream.headers_complete and not self.is_client:
                pass

    def _handle_push_promise(self, frame: Frame) -> None:
        if not self.is_client:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR,
                "Server received PUSH_PROMISE frame")
            return

        if self._remote_settings.get(SettingType.ENABLE_PUSH, 0) != 1:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR,
                "Server push is disabled")
            return

        info = PushPromiseFrame.parse(frame)
        promised_stream_id = info['promised_stream_id']

        if promised_stream_id % 2 == 1:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR,
                "Promised stream ID must be even")
            return

        stream = self.stream_manager.get_stream(promised_stream_id)
        if stream is not None and not stream.is_idle:
            self._connection_error(
                ErrorCode.PROTOCOL_ERROR,
                f"Promised stream {promised_stream_id} already exists")
            return

        self._header_buffer[promised_stream_id] = info['header_block_fragment']

        if frame.has_flag(FrameFlag.END_HEADERS):
            self._process_complete_headers(promised_stream_id, frame)
        else:
            self._continuation_expected = promised_stream_id

        is_new_stream = promised_stream_id not in self.stream_manager.streams
        push_stream = self.stream_manager.get_or_create_stream(promised_stream_id)
        self.stream_manager._closed_streams.discard(promised_stream_id)

        if is_new_stream and self.on_stream_created:
            self.on_stream_created(push_stream)

        if push_stream:
            push_stream.reserve_remote()

    def _process_complete_headers(self, stream_id: int, frame: Frame) -> None:
        if stream_id not in self._header_buffer:
            return

        header_data = self._header_buffer[stream_id]
        del self._header_buffer[stream_id]

        try:
            headers = self.hpack_decoder.decode(header_data)
        except Exception as e:
            self._connection_error(
                ErrorCode.COMPRESSION_ERROR, str(e))
            return

        stream = self.stream_manager.get_stream(stream_id)
        if stream:
            is_response = self.is_client and any(h[0] == ':status' for h in headers)
            stream.add_headers(headers, is_response=is_response)

            if is_response and stream.response_headers_complete:
                if frame.has_flag(FrameFlag.END_STREAM):
                    if self.on_response:
                        self.on_response(
                            stream_id,
                            stream.get_response_headers(),
                            stream.get_response_body()
                        )

    def send_headers(self, headers: List[Tuple[str, str]],
                     stream_id: Optional[int] = None,
                     end_stream: bool = False,
                     exclusive: bool = False,
                     stream_dependency: int = 0,
                     weight: int = 16) -> int:
        with self._lock:
            if self.state != ConnectionState.CONNECTED:
                raise ConnectionError("Connection not established")

            if stream_id is None:
                stream = self.stream_manager.create_stream()
                stream_id = stream.stream_id
                is_new_stream = True
            else:
                is_new_stream = stream_id not in self.stream_manager.streams
                if is_new_stream:
                    if (self.is_client and stream_id % 2 == 0) or \
                       (not self.is_client and stream_id % 2 == 1):
                        raise ValueError(
                            f"Invalid stream ID {stream_id} for "
                            f"{'client' if self.is_client else 'server'}")
                stream = self.stream_manager.get_or_create_stream(stream_id)

            if is_new_stream:
                if self.on_stream_created:
                    self.on_stream_created(stream)

            self.flow_controller.init_stream(stream_id)

            encoded_headers = self.hpack_encoder.encode(headers)
            max_frame_size = self._remote_settings.get(
                SettingType.MAX_FRAME_SIZE, DEFAULT_MAX_FRAME_SIZE)

            stream.add_headers(headers, is_response=not self.is_client)

            if len(encoded_headers) <= max_frame_size:
                frame = HeadersFrame.create(
                    encoded_headers, stream_id,
                    end_stream=end_stream,
                    end_headers=True,
                    exclusive=exclusive,
                    stream_dependency=stream_dependency,
                    weight=weight
                )
                stream.transition_on_send(frame.type, frame.flags)
                self._queue_frame(frame)
            else:
                first_chunk = encoded_headers[:max_frame_size]
                frame = HeadersFrame.create(
                    first_chunk, stream_id,
                    end_stream=end_stream,
                    end_headers=False,
                    exclusive=exclusive,
                    stream_dependency=stream_dependency,
                    weight=weight
                )
                stream.transition_on_send(frame.type, frame.flags)
                self._queue_frame(frame)

                remaining = encoded_headers[max_frame_size:]
                while remaining:
                    chunk = remaining[:max_frame_size]
                    remaining = remaining[max_frame_size:]
                    is_last = len(remaining) == 0

                    cont_frame = ContinuationFrame.create(
                        chunk, stream_id, end_headers=is_last
                    )
                    self._queue_frame(cont_frame)

            return stream_id

    def send_data(self, stream_id: int, data: bytes,
                  end_stream: bool = False) -> None:
        with self._lock:
            if self.state != ConnectionState.CONNECTED:
                raise ConnectionError("Connection not established")

            stream = self.stream_manager.get_stream(stream_id)
            if stream is None:
                raise ValueError(f"Stream {stream_id} does not exist")

            if not stream.can_send:
                raise StreamStateError(
                    f"Cannot send DATA on stream in {stream.state.name} state")

            max_frame_size = self._remote_settings.get(
                SettingType.MAX_FRAME_SIZE, DEFAULT_MAX_FRAME_SIZE)

            if len(data) <= max_frame_size:
                frame = DataFrame.create(
                    data, stream_id, end_stream=end_stream)
                stream.transition_on_send(frame.type, frame.flags)
                self.flow_controller.on_data_sent(frame)
                self._queue_frame(frame)
            else:
                offset = 0
                while offset < len(data):
                    chunk = data[offset:offset + max_frame_size]
                    offset += max_frame_size
                    is_last = offset >= len(data) and end_stream

                    frame = DataFrame.create(
                        chunk, stream_id,
                        end_stream=is_last
                    )
                    stream.transition_on_send(frame.type, frame.flags)
                    self.flow_controller.on_data_sent(frame)
                    self._queue_frame(frame)

    def send_rst_stream(self, stream_id: int,
                        error_code: ErrorCode = ErrorCode.NO_ERROR) -> None:
        with self._lock:
            frame = RstStreamFrame.create(stream_id, error_code)
            self._queue_frame(frame)
            self.stream_manager.close_stream(stream_id, error_code)
            self.flow_controller.remove_stream(stream_id)

    def send_ping(self, opaque_data: Optional[bytes] = None) -> None:
        with self._lock:
            if opaque_data is None:
                opaque_data = b'\x00' * 8
            frame = PingFrame.create(opaque_data)
            self._queue_frame(frame)

    def send_goaway(self, last_stream_id: int = 0,
                    error_code: ErrorCode = ErrorCode.NO_ERROR,
                    debug_data: bytes = b'') -> None:
        with self._lock:
            if self._goaway_sent:
                return

            frame = GoawayFrame.create(last_stream_id, error_code, debug_data)
            self._queue_frame(frame)
            self._goaway_sent = True

            if self.state != ConnectionState.CLOSING:
                self.state = ConnectionState.CLOSING

            if self._goaway_received:
                self.state = ConnectionState.CLOSED

    def send_window_update(self, stream_id: int, increment: int) -> None:
        with self._lock:
            frame = WindowUpdateFrame.create(increment, stream_id)
            self._queue_frame(frame)

    def send_priority(self, stream_id: int, exclusive: bool,
                      stream_dependency: int, weight: int) -> None:
        with self._lock:
            frame = PriorityFrame.create(
                stream_id, exclusive, stream_dependency, weight)
            self.stream_manager.update_priority(
                stream_id, exclusive, stream_dependency, weight)
            self._queue_frame(frame)

    def update_settings(self, settings: Dict[SettingType, int]) -> None:
        with self._lock:
            for setting_id, value in settings.items():
                if setting_id == SettingType.INITIAL_WINDOW_SIZE:
                    if value > 0x7FFFFFFF:
                        raise ValueError(
                            f"Invalid INITIAL_WINDOW_SIZE: {value}")
                elif setting_id == SettingType.MAX_FRAME_SIZE:
                    if value < DEFAULT_MAX_FRAME_SIZE or value > MAX_MAX_FRAME_SIZE:
                        raise ValueError(
                            f"Invalid MAX_FRAME_SIZE: {value}")
                elif setting_id == SettingType.ENABLE_PUSH:
                    if value not in (0, 1):
                        raise ValueError(
                            f"Invalid ENABLE_PUSH value: {value}")

                self._local_settings[setting_id] = value

            frame = SettingsFrame.create(settings)
            self._queue_frame(frame)
            self._pending_settings_ack = True

    def get_data_to_send(self) -> bytes:
        with self._write_lock:
            if not self._send_queue:
                window_updates = self.flow_controller.generate_all_window_updates()
                for frame in window_updates:
                    self._queue_frame(frame)

            if not self._send_queue:
                return b''

            send_order = self.stream_manager.get_send_order()
            for stream_id in send_order:
                stream = self.stream_manager.get_stream(stream_id)
                if not stream:
                    continue

                max_size = min(
                    self.flow_controller.available_send(stream_id),
                    self._remote_settings.get(
                        SettingType.MAX_FRAME_SIZE, DEFAULT_MAX_FRAME_SIZE)
                )

                if max_size <= 0:
                    continue

                frame = stream.dequeue_send_frame(max_size)
                if frame:
                    self.flow_controller.on_data_sent(frame)
                    self._queue_frame(frame, front=True)
                    break

            data = bytearray()
            max_frame_size = self._remote_settings.get(
                SettingType.MAX_FRAME_SIZE, DEFAULT_MAX_FRAME_SIZE)

            while self._send_queue:
                frame = self._send_queue[0]
                try:
                    encoded = FrameCodec.encode(frame, max_frame_size)
                    data.extend(encoded)
                    self._send_queue.popleft()

                    if self.on_frame_sent:
                        self.on_frame_sent(frame)
                except ValueError:
                    break

            return bytes(data)

    def _queue_frame(self, frame: Frame, front: bool = False) -> None:
        if front:
            self._send_queue.appendleft(frame)
        else:
            self._send_queue.append(frame)

        if self.on_frame_sent:
            self.on_frame_sent(frame)

    def _connection_error(self, error_code: ErrorCode, message: str) -> None:
        self.send_goaway(
            self._last_stream_id,
            error_code,
            message.encode('utf-8')
        )
        self.state = ConnectionState.CLOSED

        if self.on_connection_error:
            self.on_connection_error(error_code, message)

    def _stream_error(self, stream_id: int, error_code: ErrorCode) -> None:
        self.send_rst_stream(stream_id, error_code)

    def has_data_to_send(self) -> bool:
        with self._write_lock:
            if self._send_queue:
                return True

            for stream in self.stream_manager.get_all_streams():
                if stream.has_data_to_send() and stream.can_send:
                    if self.flow_controller.available_send(stream.stream_id) > 0:
                        return True

            pending = self.flow_controller.get_pending_window_updates()
            if pending:
                return True

            return False

    def get_stream(self, stream_id: int) -> Optional[Stream]:
        return self.stream_manager.get_stream(stream_id)

    def get_all_streams(self) -> List[Stream]:
        return self.stream_manager.get_all_streams()

    def __repr__(self) -> str:
        return (f"HTTP2Connection(is_client={self.is_client}, "
                f"state={self.state}, "
                f"streams={len(self.stream_manager.get_all_streams())})")
