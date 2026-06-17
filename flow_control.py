import threading
from typing import Dict, Optional
from constants import (
    DEFAULT_INITIAL_WINDOW_SIZE,
    CONNECTION_FLOW_CONTROL_WINDOW,
    FrameType, FrameFlag
)
from frames import Frame, WindowUpdateFrame, DataFrame
from streams import StreamManager, Stream


class FlowControlError(Exception):
    pass


class FlowController:
    def __init__(self, is_client: bool = True):
        self.is_client = is_client
        self._lock = threading.Lock()

        self._connection_send_window = CONNECTION_FLOW_CONTROL_WINDOW
        self._connection_recv_window = CONNECTION_FLOW_CONTROL_WINDOW
        self._initial_window_size = DEFAULT_INITIAL_WINDOW_SIZE

        self._stream_send_windows: Dict[int, int] = {}
        self._stream_recv_windows: Dict[int, int] = {}

        self._pending_window_updates: Dict[int, int] = {}
        self._pending_connection_update = 0

        self._auto_window_update = True
        self._window_update_threshold = 0.5

    @property
    def connection_send_window(self) -> int:
        with self._lock:
            return self._connection_send_window

    @property
    def connection_recv_window(self) -> int:
        with self._lock:
            return self._connection_recv_window

    @property
    def initial_window_size(self) -> int:
        with self._lock:
            return self._initial_window_size

    def set_initial_window_size(self, new_size: int) -> None:
        with self._lock:
            delta = new_size - self._initial_window_size
            self._initial_window_size = new_size

            for stream_id in self._stream_send_windows:
                self._stream_send_windows[stream_id] = max(
                    0, self._stream_send_windows[stream_id] + delta)

            for stream_id in self._stream_recv_windows:
                self._stream_recv_windows[stream_id] = max(
                    0, self._stream_recv_windows[stream_id] + delta)

    def init_stream(self, stream_id: int) -> None:
        with self._lock:
            if stream_id not in self._stream_send_windows:
                self._stream_send_windows[stream_id] = self._initial_window_size
            if stream_id not in self._stream_recv_windows:
                self._stream_recv_windows[stream_id] = self._initial_window_size

    def remove_stream(self, stream_id: int) -> None:
        with self._lock:
            self._stream_send_windows.pop(stream_id, None)
            self._stream_recv_windows.pop(stream_id, None)
            self._pending_window_updates.pop(stream_id, None)

    def get_stream_send_window(self, stream_id: int) -> int:
        with self._lock:
            return self._stream_send_windows.get(
                stream_id, self._initial_window_size)

    def get_stream_recv_window(self, stream_id: int) -> int:
        with self._lock:
            return self._stream_recv_windows.get(
                stream_id, self._initial_window_size)

    def can_send(self, stream_id: int, size: int) -> bool:
        with self._lock:
            stream_window = self._stream_send_windows.get(
                stream_id, self._initial_window_size)
            return (self._connection_send_window >= size and
                    stream_window >= size)

    def available_send(self, stream_id: int) -> int:
        with self._lock:
            stream_window = self._stream_send_windows.get(
                stream_id, self._initial_window_size)
            return min(self._connection_send_window, stream_window)

    def consume_send_window(self, stream_id: int, size: int) -> None:
        with self._lock:
            stream_window = self._stream_send_windows.get(
                stream_id, self._initial_window_size)

            if self._connection_send_window < size:
                raise FlowControlError(
                    f"Connection send window exceeded: "
                    f"need {size}, have {self._connection_send_window}")

            if stream_window < size:
                raise FlowControlError(
                    f"Stream {stream_id} send window exceeded: "
                    f"need {size}, have {stream_window}")

            self._connection_send_window -= size
            self._stream_send_windows[stream_id] = stream_window - size

    def update_send_window(self, stream_id: int, increment: int) -> None:
        with self._lock:
            if increment <= 0:
                raise FlowControlError(
                    f"Invalid window increment: {increment}")

            max_increment = (1 << 31) - 1
            if increment > max_increment:
                raise FlowControlError(
                    f"Window increment too large: {increment}")

            if stream_id == 0:
                new_window = self._connection_send_window + increment
                if new_window > max_increment:
                    raise FlowControlError(
                        "Connection send window size overflow")
                self._connection_send_window = new_window
            else:
                current = self._stream_send_windows.get(
                    stream_id, self._initial_window_size)
                new_window = current + increment
                if new_window > max_increment:
                    raise FlowControlError(
                        f"Stream {stream_id} send window size overflow")
                self._stream_send_windows[stream_id] = new_window

    def consume_recv_window(self, stream_id: int, size: int) -> None:
        with self._lock:
            stream_window = self._stream_recv_windows.get(
                stream_id, self._initial_window_size)

            if self._connection_recv_window < size:
                raise FlowControlError(
                    f"Connection recv window exceeded: "
                    f"need {size}, have {self._connection_recv_window}")

            if stream_window < size:
                raise FlowControlError(
                    f"Stream {stream_id} recv window exceeded: "
                    f"need {size}, have {stream_window}")

            self._connection_recv_window -= size
            self._stream_recv_windows[stream_id] = stream_window - size

            if self._auto_window_update:
                self._check_window_update(stream_id)

    def _check_window_update(self, stream_id: int) -> None:
        threshold = int(self._initial_window_size * self._window_update_threshold)

        stream_window = self._stream_recv_windows.get(
            stream_id, self._initial_window_size)
        if stream_window <= threshold:
            increment = self._initial_window_size - stream_window
            if increment > 0:
                self._pending_window_updates[stream_id] = \
                    self._pending_window_updates.get(stream_id, 0) + increment

        conn_threshold = int(
            CONNECTION_FLOW_CONTROL_WINDOW * self._window_update_threshold)
        if self._connection_recv_window <= conn_threshold:
            increment = CONNECTION_FLOW_CONTROL_WINDOW - \
                self._connection_recv_window
            if increment > 0:
                self._pending_connection_update += increment

    def get_pending_window_updates(self) -> Dict[int, int]:
        with self._lock:
            updates = dict(self._pending_window_updates)
            if self._pending_connection_update > 0:
                updates[0] = self._pending_connection_update
            return updates

    def clear_pending_update(self, stream_id: int) -> None:
        with self._lock:
            if stream_id == 0:
                self._pending_connection_update = 0
                self._connection_recv_window = CONNECTION_FLOW_CONTROL_WINDOW
            else:
                self._pending_window_updates.pop(stream_id, None)
                self._stream_recv_windows[stream_id] = self._initial_window_size

    def on_data_sent(self, frame: Frame) -> None:
        if frame.type != FrameType.DATA:
            return

        size = frame.length
        if frame.has_flag(FrameFlag.PADDED):
            pad_len = frame.payload[0]
            size -= (1 + pad_len)

        self.consume_send_window(frame.stream_id, size)

    def on_data_received(self, frame: Frame) -> None:
        if frame.type != FrameType.DATA:
            return

        size = frame.length
        if frame.has_flag(FrameFlag.PADDED):
            pad_len = frame.payload[0]
            size -= (1 + pad_len)

        self.consume_recv_window(frame.stream_id, size)

    def on_window_update_received(self, frame: Frame) -> None:
        if frame.type != FrameType.WINDOW_UPDATE:
            return

        increment = WindowUpdateFrame.parse(frame)
        self.update_send_window(frame.stream_id, increment)

    def generate_window_update(self, stream_id: int) -> Optional[Frame]:
        with self._lock:
            if stream_id == 0:
                increment = self._pending_connection_update
            else:
                increment = self._pending_window_updates.get(stream_id, 0)

            if increment <= 0:
                return None

            max_increment = (1 << 31) - 1
            if increment > max_increment:
                increment = max_increment

            self.clear_pending_update(stream_id)

            return WindowUpdateFrame.create(increment, stream_id)

    def generate_all_window_updates(self) -> list:
        updates = []
        pending = self.get_pending_window_updates()

        for stream_id, increment in pending.items():
            if increment > 0:
                max_increment = (1 << 31) - 1
                if increment > max_increment:
                    increment = max_increment

                self.clear_pending_update(stream_id)
                updates.append(WindowUpdateFrame.create(increment, stream_id))

        return updates

    def set_auto_window_update(self, enabled: bool) -> None:
        with self._lock:
            self._auto_window_update = enabled

    def set_window_update_threshold(self, threshold: float) -> None:
        with self._lock:
            if 0 < threshold < 1:
                self._window_update_threshold = threshold

    def __repr__(self) -> str:
        with self._lock:
            return (f"FlowController("
                    f"conn_send={self._connection_send_window}, "
                    f"conn_recv={self._connection_recv_window}, "
                    f"initial={self._initial_window_size}, "
                    f"streams={len(self._stream_send_windows)})")
