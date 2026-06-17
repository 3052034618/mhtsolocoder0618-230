import threading
from typing import Optional, List, Dict, Tuple, Set
from collections import deque
from constants import StreamState, FrameType, FrameFlag, ErrorCode, MAX_STREAM_ID
from frames import Frame, DataFrame, HeadersFrame


class StreamStateError(Exception):
    pass


class StreamPriority:
    def __init__(self, exclusive: bool = False,
                 stream_dependency: int = 0,
                 weight: int = 16):
        self.exclusive = exclusive
        self.stream_dependency = stream_dependency
        self.weight = weight

    def __repr__(self) -> str:
        return (f"StreamPriority(exclusive={self.exclusive}, "
                f"dependency={self.stream_dependency}, weight={self.weight})")


class Stream:
    def __init__(self, stream_id: int, is_client: bool = True):
        self.stream_id = stream_id
        self.is_client = is_client
        self.state = StreamState.IDLE
        self.priority = StreamPriority()
        self.send_buffer = deque()
        self.recv_buffer = deque()
        self.send_window = 0
        self.recv_window = 0
        self.headers: List[Tuple[str, str]] = []
        self.response_headers: List[Tuple[str, str]] = []
        self.body = bytearray()
        self.response_body = bytearray()
        self.headers_complete = False
        self.response_headers_complete = False
        self.error_code: Optional[ErrorCode] = None
        self._lock = threading.Lock()

    @property
    def is_idle(self) -> bool:
        return self.state == StreamState.IDLE

    @property
    def is_open(self) -> bool:
        return self.state == StreamState.OPEN

    @property
    def is_half_closed_local(self) -> bool:
        return self.state == StreamState.HALF_CLOSED_LOCAL

    @property
    def is_half_closed_remote(self) -> bool:
        return self.state == StreamState.HALF_CLOSED_REMOTE

    @property
    def is_closed(self) -> bool:
        return self.state == StreamState.CLOSED

    @property
    def can_send(self) -> bool:
        return self.state in (StreamState.OPEN, StreamState.HALF_CLOSED_REMOTE)

    @property
    def can_receive(self) -> bool:
        return self.state in (StreamState.OPEN, StreamState.HALF_CLOSED_LOCAL)

    def transition_on_send(self, frame_type: FrameType,
                           flags: int = 0) -> None:
        with self._lock:
            end_stream = (flags & FrameFlag.END_STREAM) != 0

            if self.state == StreamState.IDLE:
                if frame_type in (FrameType.HEADERS, FrameType.PUSH_PROMISE):
                    self.state = (StreamState.OPEN if not end_stream
                                  else StreamState.HALF_CLOSED_LOCAL)
                else:
                    raise StreamStateError(
                        f"Cannot send {frame_type.name} on IDLE stream")

            elif self.state == StreamState.RESERVED_LOCAL:
                if frame_type == FrameType.HEADERS:
                    self.state = (StreamState.HALF_CLOSED_REMOTE if not end_stream
                                  else StreamState.CLOSED)
                elif frame_type == FrameType.RST_STREAM:
                    self.state = StreamState.CLOSED
                else:
                    raise StreamStateError(
                        f"Cannot send {frame_type.name} on RESERVED_LOCAL stream")

            elif self.state == StreamState.OPEN:
                if frame_type in (FrameType.DATA, FrameType.HEADERS):
                    if end_stream:
                        self.state = StreamState.HALF_CLOSED_LOCAL
                elif frame_type == FrameType.RST_STREAM:
                    self.state = StreamState.CLOSED

            elif self.state == StreamState.HALF_CLOSED_REMOTE:
                if frame_type in (FrameType.DATA, FrameType.HEADERS):
                    if end_stream:
                        self.state = StreamState.CLOSED
                elif frame_type == FrameType.RST_STREAM:
                    self.state = StreamState.CLOSED

            elif self.state in (StreamState.HALF_CLOSED_LOCAL,
                                StreamState.CLOSED):
                if frame_type != FrameType.PRIORITY:
                    raise StreamStateError(
                        f"Cannot send {frame_type.name} on {self.state.name} stream")

    def transition_on_recv(self, frame_type: FrameType,
                           flags: int = 0) -> None:
        with self._lock:
            end_stream = (flags & FrameFlag.END_STREAM) != 0

            if self.state == StreamState.IDLE:
                if frame_type in (FrameType.HEADERS, FrameType.PUSH_PROMISE):
                    self.state = (StreamState.OPEN if not end_stream
                                  else StreamState.HALF_CLOSED_REMOTE)
                elif frame_type == FrameType.PRIORITY:
                    pass
                else:
                    raise StreamStateError(
                        f"Cannot receive {frame_type.name} on IDLE stream")

            elif self.state == StreamState.RESERVED_REMOTE:
                if frame_type == FrameType.HEADERS:
                    self.state = (StreamState.HALF_CLOSED_LOCAL if not end_stream
                                  else StreamState.CLOSED)
                elif frame_type == FrameType.RST_STREAM:
                    self.state = StreamState.CLOSED
                else:
                    raise StreamStateError(
                        f"Cannot receive {frame_type.name} on RESERVED_REMOTE stream")

            elif self.state == StreamState.OPEN:
                if frame_type in (FrameType.DATA, FrameType.HEADERS):
                    if end_stream:
                        self.state = StreamState.HALF_CLOSED_REMOTE
                elif frame_type == FrameType.RST_STREAM:
                    self.state = StreamState.CLOSED

            elif self.state == StreamState.HALF_CLOSED_LOCAL:
                if frame_type in (FrameType.DATA, FrameType.HEADERS):
                    if end_stream:
                        self.state = StreamState.CLOSED
                elif frame_type == FrameType.RST_STREAM:
                    self.state = StreamState.CLOSED

            elif self.state == StreamState.HALF_CLOSED_REMOTE:
                if frame_type == FrameType.RST_STREAM:
                    self.state = StreamState.CLOSED
                elif frame_type == FrameType.PRIORITY:
                    pass
                else:
                    raise StreamStateError(
                        f"Cannot receive {frame_type.name} on "
                        f"HALF_CLOSED_REMOTE stream")

            elif self.state == StreamState.CLOSED:
                if frame_type not in (FrameType.PRIORITY, FrameType.RST_STREAM):
                    raise StreamStateError(
                        f"Cannot receive {frame_type.name} on CLOSED stream")

    def reserve_local(self) -> None:
        with self._lock:
            if self.state != StreamState.IDLE:
                raise StreamStateError(
                    f"Cannot reserve stream in {self.state.name} state")
            self.state = StreamState.RESERVED_LOCAL

    def reserve_remote(self) -> None:
        with self._lock:
            if self.state != StreamState.IDLE:
                raise StreamStateError(
                    f"Cannot reserve stream in {self.state.name} state")
            self.state = StreamState.RESERVED_REMOTE

    def reset(self, error_code: ErrorCode = ErrorCode.NO_ERROR) -> None:
        with self._lock:
            self.state = StreamState.CLOSED
            self.error_code = error_code

    def queue_send_frame(self, frame: Frame) -> None:
        with self._lock:
            self.send_buffer.append(frame)

    def dequeue_send_frame(self, max_size: int) -> Optional[Frame]:
        with self._lock:
            if not self.send_buffer:
                return None

            frame = self.send_buffer[0]
            if frame.length <= max_size or frame.type != FrameType.DATA:
                return self.send_buffer.popleft()

            data, padding = DataFrame.parse(frame)
            chunk = data[:max_size]
            remaining = data[max_size:]

            new_frame = DataFrame.create(
                chunk, frame.stream_id,
                end_stream=False,
                padding=padding
            )
            new_frame.flags = frame.flags & ~FrameFlag.END_STREAM

            remaining_frame = DataFrame.create(
                remaining, frame.stream_id,
                end_stream=frame.has_flag(FrameFlag.END_STREAM),
                padding=padding
            )

            self.send_buffer[0] = remaining_frame
            return new_frame

    def has_data_to_send(self) -> bool:
        with self._lock:
            return len(self.send_buffer) > 0

    def queue_recv_frame(self, frame: Frame) -> None:
        with self._lock:
            self.recv_buffer.append(frame)

    def dequeue_recv_frame(self) -> Optional[Frame]:
        with self._lock:
            if self.recv_buffer:
                return self.recv_buffer.popleft()
            return None

    def add_headers(self, headers: List[Tuple[str, str]],
                    is_response: bool = False) -> None:
        with self._lock:
            if is_response:
                self.response_headers.extend(headers)
                self.response_headers_complete = True
            else:
                self.headers.extend(headers)
                self.headers_complete = True

    def add_body_data(self, data: bytes,
                      is_response: bool = False) -> None:
        with self._lock:
            if is_response:
                self.response_body.extend(data)
            else:
                self.body.extend(data)

    def get_headers(self) -> List[Tuple[str, str]]:
        with self._lock:
            return list(self.headers)

    def get_response_headers(self) -> List[Tuple[str, str]]:
        with self._lock:
            return list(self.response_headers)

    def get_body(self) -> bytes:
        with self._lock:
            return bytes(self.body)

    def get_response_body(self) -> bytes:
        with self._lock:
            return bytes(self.response_body)

    def set_priority(self, exclusive: bool,
                     stream_dependency: int,
                     weight: int) -> None:
        with self._lock:
            self.priority = StreamPriority(exclusive, stream_dependency, weight)

    def get_priority(self) -> StreamPriority:
        with self._lock:
            return StreamPriority(
                self.priority.exclusive,
                self.priority.stream_dependency,
                self.priority.weight
            )

    def __repr__(self) -> str:
        return (f"Stream(id={self.stream_id}, state={self.state.name}, "
                f"send_window={self.send_window}, "
                f"recv_window={self.recv_window}, "
                f"queued_frames={len(self.send_buffer)})")


class PriorityTreeNode:
    def __init__(self, stream: Stream):
        self.stream = stream
        self.parent: Optional['PriorityTreeNode'] = None
        self.children: Dict[int, 'PriorityTreeNode'] = {}
        self.weight = stream.priority.weight

    @property
    def stream_id(self) -> int:
        return self.stream.stream_id


class PriorityTree:
    def __init__(self):
        self.root = PriorityTreeNode(Stream(0))
        self.nodes: Dict[int, PriorityTreeNode] = {0: self.root}
        self._lock = threading.Lock()

    def add_stream(self, stream: Stream) -> None:
        with self._lock:
            if stream.stream_id in self.nodes:
                return

            node = PriorityTreeNode(stream)
            self.nodes[stream.stream_id] = node

            dep = stream.priority.stream_dependency
            if dep == 0 or dep not in self.nodes:
                dep = 0

            parent = self.nodes[dep]

            if stream.priority.exclusive:
                for child_id, child_node in list(parent.children.items()):
                    child_node.parent = node
                    node.children[child_id] = child_node
                parent.children.clear()

            node.parent = parent
            parent.children[stream.stream_id] = node

    def remove_stream(self, stream_id: int) -> None:
        with self._lock:
            if stream_id not in self.nodes or stream_id == 0:
                return

            node = self.nodes[stream_id]
            parent = node.parent

            if parent is not None:
                del parent.children[stream_id]

                for child_id, child_node in list(node.children.items()):
                    child_node.parent = parent
                    parent.children[child_id] = child_node

            del self.nodes[stream_id]

    def update_priority(self, stream_id: int, exclusive: bool,
                        stream_dependency: int, weight: int) -> None:
        with self._lock:
            if stream_id not in self.nodes:
                return

            node = self.nodes[stream_id]
            node.weight = weight
            node.stream.priority.weight = weight

            if stream_dependency == stream_id:
                raise ValueError("Stream cannot depend on itself")

            new_dep = stream_dependency
            if new_dep == 0 or new_dep not in self.nodes:
                new_dep = 0

            new_parent = self.nodes[new_dep]

            current = new_parent
            while current is not None:
                if current.stream_id == stream_id:
                    current = self.root
                    break
                current = current.parent

            if node.parent == new_parent and not exclusive:
                return

            if node.parent is not None:
                del node.parent.children[stream_id]

            if exclusive:
                for child_id, child_node in list(new_parent.children.items()):
                    if child_id != stream_id:
                        child_node.parent = node
                        node.children[child_id] = child_node
                new_parent.children.clear()

            node.parent = new_parent
            new_parent.children[stream_id] = node

    def get_send_order(self, active_streams: Set[int]) -> List[int]:
        with self._lock:
            result = []
            self._walk_tree(self.root, active_streams, result)
            return result

    def _walk_tree(self, node: PriorityTreeNode,
                   active_streams: Set[int],
                   result: List[int]) -> None:
        if node.stream_id != 0 and node.stream_id in active_streams:
            if node.stream.has_data_to_send() and node.stream.can_send:
                result.append(node.stream_id)

        children = sorted(
            node.children.values(),
            key=lambda n: n.weight,
            reverse=True
        )

        for child in children:
            self._walk_tree(child, active_streams, result)


class StreamManager:
    def __init__(self, is_client: bool = True,
                 max_concurrent_streams: Optional[int] = None):
        self.is_client = is_client
        self.max_concurrent_streams = max_concurrent_streams
        self.streams: Dict[int, Stream] = {}
        self.priority_tree = PriorityTree()
        self.next_stream_id = 1 if is_client else 2
        self._lock = threading.Lock()
        self._closed_streams: Set[int] = set()

    def create_stream(self, stream_id: Optional[int] = None) -> Stream:
        with self._lock:
            if stream_id is None:
                stream_id = self._get_next_stream_id()
            elif stream_id in self.streams:
                raise ValueError(f"Stream {stream_id} already exists")

            if (self.max_concurrent_streams is not None and
                    self._count_active_streams() >= self.max_concurrent_streams):
                raise RuntimeError("Maximum concurrent streams exceeded")

            stream = Stream(stream_id, self.is_client)
            self.streams[stream_id] = stream
            self.priority_tree.add_stream(stream)

            return stream

    def get_stream(self, stream_id: int) -> Optional[Stream]:
        with self._lock:
            return self.streams.get(stream_id)

    def get_or_create_stream(self, stream_id: int) -> Stream:
        with self._lock:
            if stream_id in self.streams:
                return self.streams[stream_id]

            if (self.is_client and stream_id % 2 == 0) or \
               (not self.is_client and stream_id % 2 == 1):
                raise ValueError(
                    f"Invalid stream ID {stream_id} for "
                    f"{'client' if self.is_client else 'server'}")

            if (self.max_concurrent_streams is not None and
                    self._count_active_streams() >= self.max_concurrent_streams):
                raise RuntimeError("Maximum concurrent streams exceeded")

            stream = Stream(stream_id, self.is_client)
            self.streams[stream_id] = stream
            self.priority_tree.add_stream(stream)

            return stream

    def remove_stream(self, stream_id: int) -> None:
        with self._lock:
            if stream_id in self.streams:
                del self.streams[stream_id]
                self.priority_tree.remove_stream(stream_id)
                self._closed_streams.add(stream_id)

    def close_stream(self, stream_id: int,
                     error_code: ErrorCode = ErrorCode.NO_ERROR) -> None:
        with self._lock:
            stream = self.streams.get(stream_id)
            if stream:
                stream.reset(error_code)
                self._closed_streams.add(stream_id)

    def _get_next_stream_id(self) -> int:
        stream_id = self.next_stream_id
        while stream_id in self.streams or stream_id in self._closed_streams:
            stream_id += 2
            if stream_id > MAX_STREAM_ID:
                raise RuntimeError("Exhausted stream IDs")
        self.next_stream_id = stream_id + 2
        return stream_id

    def _count_active_streams(self) -> int:
        count = 0
        for stream in self.streams.values():
            if stream.state in (StreamState.OPEN,
                                StreamState.HALF_CLOSED_LOCAL,
                                StreamState.HALF_CLOSED_REMOTE):
                count += 1
        return count

    def get_active_streams(self) -> Set[int]:
        with self._lock:
            return {
                stream_id for stream_id, stream in self.streams.items()
                if stream.state in (StreamState.OPEN,
                                    StreamState.HALF_CLOSED_LOCAL,
                                    StreamState.HALF_CLOSED_REMOTE)
            }

    def get_send_order(self) -> List[int]:
        active = self.get_active_streams()
        return self.priority_tree.get_send_order(active)

    def update_priority(self, stream_id: int, exclusive: bool,
                        stream_dependency: int, weight: int) -> None:
        with self._lock:
            stream = self.streams.get(stream_id)
            if stream:
                stream.set_priority(exclusive, stream_dependency, weight)
                self.priority_tree.update_priority(
                    stream_id, exclusive, stream_dependency, weight)

    def set_max_concurrent_streams(self, max_streams: int) -> None:
        with self._lock:
            self.max_concurrent_streams = max_streams

    def get_all_streams(self) -> List[Stream]:
        with self._lock:
            return list(self.streams.values())

    def __repr__(self) -> str:
        with self._lock:
            return (f"StreamManager(is_client={self.is_client}, "
                    f"active_streams={self._count_active_streams()}, "
                    f"total_streams={len(self.streams)})")
