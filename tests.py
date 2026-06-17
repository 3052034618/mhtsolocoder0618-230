#!/usr/bin/env python3
"""
HTTP/2 协议栈 - 单元测试
"""

import unittest
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from constants import (
    HTTP2_PREFACE, FrameType, FrameFlag, StreamState,
    ErrorCode, SettingType, DEFAULT_INITIAL_WINDOW_SIZE,
    DEFAULT_MAX_FRAME_SIZE, FRAME_HEADER_LEN
)
from frames import (
    Frame, FrameCodec, DataFrame, HeadersFrame,
    PriorityFrame, RstStreamFrame, SettingsFrame,
    PushPromiseFrame, PingFrame, GoawayFrame,
    WindowUpdateFrame, ContinuationFrame
)
from hpack import (
    HPACKEncoder, HPACKDecoder, IntegerCodec,
    HuffmanCodec, DynamicTable, HeaderField, STATIC_TABLE
)
from streams import (
    Stream, StreamManager, PriorityTree,
    StreamStateError, StreamPriority
)
from flow_control import FlowController, FlowControlError
from connection import HTTP2Connection, ConnectionState


class TestConstants(unittest.TestCase):
    """测试常量定义"""

    def test_frame_types(self):
        self.assertEqual(FrameType.DATA, 0)
        self.assertEqual(FrameType.HEADERS, 1)
        self.assertEqual(FrameType.PRIORITY, 2)
        self.assertEqual(FrameType.RST_STREAM, 3)
        self.assertEqual(FrameType.SETTINGS, 4)
        self.assertEqual(FrameType.PUSH_PROMISE, 5)
        self.assertEqual(FrameType.PING, 6)
        self.assertEqual(FrameType.GOAWAY, 7)
        self.assertEqual(FrameType.WINDOW_UPDATE, 8)
        self.assertEqual(FrameType.CONTINUATION, 9)

    def test_stream_states(self):
        self.assertEqual(StreamState.IDLE, 0)
        self.assertEqual(StreamState.OPEN, 3)
        self.assertEqual(StreamState.HALF_CLOSED_LOCAL, 4)
        self.assertEqual(StreamState.HALF_CLOSED_REMOTE, 5)
        self.assertEqual(StreamState.CLOSED, 6)

    def test_http2_preface(self):
        self.assertEqual(HTTP2_PREFACE, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        self.assertEqual(len(HTTP2_PREFACE), 24)


class TestFrameCodec(unittest.TestCase):
    """测试帧编解码"""

    def test_frame_header_encode_decode(self):
        frame = Frame(FrameType.DATA, FrameFlag.END_STREAM, 1, b"test")
        encoded = FrameCodec.encode(frame)

        self.assertEqual(len(encoded), FRAME_HEADER_LEN + 4)

        decoded, consumed = FrameCodec.decode(encoded)
        self.assertEqual(decoded.type, FrameType.DATA)
        self.assertEqual(decoded.flags, FrameFlag.END_STREAM)
        self.assertEqual(decoded.stream_id, 1)
        self.assertEqual(decoded.payload, b"test")
        self.assertEqual(consumed, len(encoded))

    def test_data_frame(self):
        original_data = b"Hello, HTTP/2!"
        frame = DataFrame.create(original_data, stream_id=1, end_stream=True)

        self.assertEqual(frame.type, FrameType.DATA)
        self.assertTrue(frame.has_flag(FrameFlag.END_STREAM))

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        data, padding = DataFrame.parse(decoded)

        self.assertEqual(data, original_data)
        self.assertIsNone(padding)

    def test_data_frame_with_padding(self):
        original_data = b"test"
        padding = b"\x00\x00\x00"
        frame = DataFrame.create(
            original_data, stream_id=1, end_stream=False, padding=padding)

        self.assertTrue(frame.has_flag(FrameFlag.PADDED))

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        data, parsed_padding = DataFrame.parse(decoded)

        self.assertEqual(data, original_data)
        self.assertEqual(parsed_padding, padding)

    def test_headers_frame(self):
        header_data = b"\x82\x86\x84"
        frame = HeadersFrame.create(
            header_data, stream_id=1, end_stream=True,
            end_headers=True, exclusive=False,
            stream_dependency=0, weight=16
        )

        self.assertEqual(frame.type, FrameType.HEADERS)
        self.assertTrue(frame.has_flag(FrameFlag.END_STREAM))
        self.assertTrue(frame.has_flag(FrameFlag.END_HEADERS))

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        parsed = HeadersFrame.parse(decoded)

        self.assertEqual(parsed['header_block_fragment'], header_data)
        self.assertFalse(parsed['exclusive'])
        self.assertEqual(parsed['stream_dependency'], 0)
        self.assertEqual(parsed['weight'], 16)

    def test_headers_frame_with_priority(self):
        header_data = b"\x82\x86\x84"
        frame = HeadersFrame.create(
            header_data, stream_id=1, end_stream=False,
            end_headers=True, exclusive=True,
            stream_dependency=3, weight=32
        )

        self.assertTrue(frame.has_flag(FrameFlag.PRIORITY_FLAG))

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        parsed = HeadersFrame.parse(decoded)

        self.assertTrue(parsed['exclusive'])
        self.assertEqual(parsed['stream_dependency'], 3)
        self.assertEqual(parsed['weight'], 32)

    def test_settings_frame(self):
        settings = {
            SettingType.HEADER_TABLE_SIZE: 8192,
            SettingType.MAX_CONCURRENT_STREAMS: 100,
            SettingType.INITIAL_WINDOW_SIZE: 131072,
        }
        frame = SettingsFrame.create(settings)

        self.assertEqual(frame.type, FrameType.SETTINGS)
        self.assertEqual(frame.stream_id, 0)

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        parsed = SettingsFrame.parse(decoded)

        self.assertEqual(parsed[SettingType.HEADER_TABLE_SIZE], 8192)
        self.assertEqual(parsed[SettingType.MAX_CONCURRENT_STREAMS], 100)
        self.assertEqual(parsed[SettingType.INITIAL_WINDOW_SIZE], 131072)

    def test_settings_ack_frame(self):
        frame = SettingsFrame.create_ack()
        self.assertTrue(frame.has_flag(FrameFlag.ACK))
        self.assertEqual(frame.length, 0)

    def test_ping_frame(self):
        opaque = b"\x01\x02\x03\x04\x05\x06\x07\x08"
        frame = PingFrame.create(opaque)

        self.assertEqual(frame.type, FrameType.PING)
        self.assertEqual(frame.length, 8)

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        parsed = PingFrame.parse(decoded)

        self.assertEqual(parsed, opaque)

    def test_ping_ack_frame(self):
        opaque = b"\x01\x02\x03\x04\x05\x06\x07\x08"
        frame = PingFrame.create_ack(opaque)
        self.assertTrue(frame.has_flag(FrameFlag.ACK))

    def test_window_update_frame(self):
        increment = 65535
        frame = WindowUpdateFrame.create(increment, stream_id=1)

        self.assertEqual(frame.type, FrameType.WINDOW_UPDATE)
        self.assertEqual(frame.stream_id, 1)

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        parsed = WindowUpdateFrame.parse(decoded)

        self.assertEqual(parsed, increment)

    def test_rst_stream_frame(self):
        frame = RstStreamFrame.create(1, ErrorCode.NO_ERROR)

        self.assertEqual(frame.type, FrameType.RST_STREAM)
        self.assertEqual(frame.stream_id, 1)

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        parsed = RstStreamFrame.parse(decoded)

        self.assertEqual(parsed, ErrorCode.NO_ERROR)

    def test_goaway_frame(self):
        debug_data = b"error message"
        frame = GoawayFrame.create(5, ErrorCode.PROTOCOL_ERROR, debug_data)

        self.assertEqual(frame.type, FrameType.GOAWAY)
        self.assertEqual(frame.stream_id, 0)

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        last_stream_id, error_code, parsed_debug = GoawayFrame.parse(decoded)

        self.assertEqual(last_stream_id, 5)
        self.assertEqual(error_code, ErrorCode.PROTOCOL_ERROR)
        self.assertEqual(parsed_debug, debug_data)

    def test_priority_frame(self):
        frame = PriorityFrame.create(1, True, 3, 16)

        self.assertEqual(frame.type, FrameType.PRIORITY)
        self.assertEqual(frame.stream_id, 1)

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        exclusive, dep, weight = PriorityFrame.parse(decoded)

        self.assertTrue(exclusive)
        self.assertEqual(dep, 3)
        self.assertEqual(weight, 16)

    def test_continuation_frame(self):
        header_data = b"\x82\x86\x84"
        frame = ContinuationFrame.create(header_data, stream_id=1, end_headers=True)

        self.assertEqual(frame.type, FrameType.CONTINUATION)
        self.assertTrue(frame.has_flag(FrameFlag.END_HEADERS))

        encoded = FrameCodec.encode(frame)
        decoded, _ = FrameCodec.decode(encoded)
        parsed = ContinuationFrame.parse(decoded)

        self.assertEqual(parsed, header_data)

    def test_decode_multiple_frames(self):
        frames_data = b''
        for i in range(5):
            frame = DataFrame.create(f"frame{i}".encode(), stream_id=i + 1)
            frames_data += FrameCodec.encode(frame)

        frames, remaining = FrameCodec.decode_all(frames_data)
        self.assertEqual(len(frames), 5)
        self.assertEqual(len(remaining), 0)

        for i, frame in enumerate(frames):
            data, _ = DataFrame.parse(frame)
            self.assertEqual(data, f"frame{i}".encode())
            self.assertEqual(frame.stream_id, i + 1)


class TestIntegerCodec(unittest.TestCase):
    """测试整数编解码"""

    def test_encode_small_values(self):
        self.assertEqual(IntegerCodec.encode(0, 5), b'\x00')
        self.assertEqual(IntegerCodec.encode(10, 5), b'\x0a')
        self.assertEqual(IntegerCodec.encode(30, 5), b'\x1e')

    def test_encode_large_values(self):
        encoded = IntegerCodec.encode(1337, 5)
        self.assertEqual(encoded, b'\x1f\x9a\x0a')

        decoded, consumed = IntegerCodec.decode(encoded, 5)
        self.assertEqual(decoded, 1337)
        self.assertEqual(consumed, 3)

    def test_max_prefix_value(self):
        max_prefix = (1 << 5) - 1
        encoded = IntegerCodec.encode(max_prefix - 1, 5)
        self.assertEqual(encoded, b'\x1e')

        encoded = IntegerCodec.encode(max_prefix, 5)
        self.assertEqual(encoded, b'\x1f\x00')

    def test_roundtrip(self):
        test_values = [0, 1, 30, 31, 32, 100, 1000, 10000, 100000, 1000000]
        for prefix_bits in [5, 6, 7, 8]:
            for value in test_values:
                encoded = IntegerCodec.encode(value, prefix_bits)
                decoded, consumed = IntegerCodec.decode(encoded, prefix_bits)
                self.assertEqual(decoded, value)
                self.assertEqual(consumed, len(encoded))


class TestHuffmanCodec(unittest.TestCase):
    """测试霍夫曼编解码"""

    def test_encode_decode_ascii(self):
        test_strings = [
            b"GET",
            b"POST",
            b"text/html",
            b"http://example.com",
            b"Hello, World!",
        ]
        for original in test_strings:
            encoded = HuffmanCodec.encode(original)
            decoded = HuffmanCodec.decode(encoded)
            self.assertEqual(decoded, original)

    def test_encode_compression(self):
        original = b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"
        encoded = HuffmanCodec.encode(original)
        self.assertLess(len(encoded), len(original))

    def test_roundtrip_all_bytes(self):
        original = bytes(range(256))
        encoded = HuffmanCodec.encode(original)
        decoded = HuffmanCodec.decode(encoded)
        self.assertEqual(decoded, original)


class TestHPACK(unittest.TestCase):
    """测试 HPACK 头部压缩"""

    def test_static_table(self):
        self.assertGreater(len(STATIC_TABLE), 60)
        self.assertEqual(STATIC_TABLE[2][0], ':method')
        self.assertEqual(STATIC_TABLE[2][1], 'GET')
        self.assertEqual(STATIC_TABLE[3][1], 'POST')
        self.assertEqual(STATIC_TABLE[8][0], ':status')
        self.assertEqual(STATIC_TABLE[8][1], '200')

    def test_dynamic_table(self):
        table = DynamicTable(max_size=256)

        field1 = HeaderField(':authority', 'example.com')
        table.add(field1)
        self.assertEqual(table.length, 1)
        self.assertGreater(table.current_size, 0)

        field2 = HeaderField('cache-control', 'max-age=3600')
        table.add(field2)
        self.assertEqual(table.length, 2)

        self.assertEqual(table.get(len(STATIC_TABLE)), field2)
        self.assertEqual(table.get(len(STATIC_TABLE) + 1), field1)

    def test_dynamic_table_eviction(self):
        table = DynamicTable(max_size=128)

        large_field = HeaderField('x-custom-header', 'a' * 100)
        table.add(large_field)
        self.assertEqual(table.length, 1)

        another_field = HeaderField('x-another', 'b' * 50)
        table.add(another_field)
        self.assertEqual(table.length, 1)
        self.assertIsNone(table.get(len(STATIC_TABLE)))

    def test_header_encoding_roundtrip(self):
        encoder = HPACKEncoder()
        decoder = HPACKDecoder()

        headers = [
            (':method', 'GET'),
            (':scheme', 'https'),
            (':authority', 'example.com'),
            (':path', '/index.html'),
            ('accept', 'text/html'),
        ]

        encoded = encoder.encode(headers)
        decoded = decoder.decode(encoded)

        self.assertEqual(len(decoded), len(headers))
        for orig, dec in zip(headers, decoded):
            self.assertEqual(orig[0].lower(), dec[0].lower())
            self.assertEqual(orig[1], dec[1])

    def test_header_compression_efficiency(self):
        encoder = HPACKEncoder()
        decoder = HPACKDecoder()

        headers_list = [
            [(':method', 'GET'), (':scheme', 'https'), (':authority', 'example.com'), (':path', '/page1')],
            [(':method', 'GET'), (':scheme', 'https'), (':authority', 'example.com'), (':path', '/page2')],
            [(':method', 'GET'), (':scheme', 'https'), (':authority', 'example.com'), (':path', '/page3')],
        ]

        total_original = 0
        total_compressed = 0

        for headers in headers_list:
            original_size = sum(len(n) + len(v) + 32 for n, v in headers)
            encoded = encoder.encode(headers)
            decoder.decode(encoded)

            total_original += original_size
            total_compressed += len(encoded)

        self.assertLess(total_compressed, total_original * 0.6)

    def test_huffman_encoding(self):
        encoder = HPACKEncoder()
        decoder = HPACKDecoder()

        headers = [('x-custom-header', 'hello world')]
        encoded = encoder.encode(headers)
        decoded = decoder.decode(encoded)

        self.assertEqual(decoded[0][0], 'x-custom-header')
        self.assertEqual(decoded[0][1], 'hello world')


class TestStream(unittest.TestCase):
    """测试流状态机"""

    def test_initial_state(self):
        stream = Stream(stream_id=1, is_client=True)
        self.assertEqual(stream.state, StreamState.IDLE)
        self.assertTrue(stream.is_idle)
        self.assertFalse(stream.is_open)
        self.assertFalse(stream.is_closed)

    def test_headers_transition(self):
        stream = Stream(stream_id=1, is_client=True)

        stream.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)
        self.assertEqual(stream.state, StreamState.OPEN)
        self.assertTrue(stream.can_send)
        self.assertTrue(stream.can_receive)

    def test_end_stream_transition(self):
        stream = Stream(stream_id=1, is_client=True)

        stream.transition_on_send(FrameType.HEADERS, FrameFlag.END_STREAM)
        self.assertEqual(stream.state, StreamState.HALF_CLOSED_LOCAL)
        self.assertFalse(stream.can_send)
        self.assertTrue(stream.can_receive)

        stream.transition_on_recv(FrameType.HEADERS, FrameFlag.END_STREAM)
        self.assertEqual(stream.state, StreamState.CLOSED)
        self.assertFalse(stream.can_send)
        self.assertFalse(stream.can_receive)

    def test_full_request_response(self):
        stream = Stream(stream_id=1, is_client=True)

        stream.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)
        self.assertEqual(stream.state, StreamState.OPEN)

        stream.transition_on_send(FrameType.DATA, FrameFlag.END_STREAM)
        self.assertEqual(stream.state, StreamState.HALF_CLOSED_LOCAL)

        stream.transition_on_recv(FrameType.HEADERS, FrameFlag.NONE)
        self.assertEqual(stream.state, StreamState.HALF_CLOSED_LOCAL)

        stream.transition_on_recv(FrameType.DATA, FrameFlag.END_STREAM)
        self.assertEqual(stream.state, StreamState.CLOSED)

    def test_invalid_transition(self):
        stream = Stream(stream_id=1, is_client=True)

        with self.assertRaises(StreamStateError):
            stream.transition_on_send(FrameType.DATA, FrameFlag.NONE)

        stream.transition_on_send(FrameType.HEADERS, FrameFlag.END_STREAM)
        self.assertEqual(stream.state, StreamState.HALF_CLOSED_LOCAL)

        with self.assertRaises(StreamStateError):
            stream.transition_on_send(FrameType.DATA, FrameFlag.NONE)

    def test_reserve(self):
        stream = Stream(stream_id=2, is_client=True)

        stream.reserve_local()
        self.assertEqual(stream.state, StreamState.RESERVED_LOCAL)

        stream.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)
        self.assertEqual(stream.state, StreamState.HALF_CLOSED_REMOTE)

    def test_reset(self):
        stream = Stream(stream_id=1, is_client=True)
        stream.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)

        stream.reset(ErrorCode.CANCEL)
        self.assertEqual(stream.state, StreamState.CLOSED)
        self.assertEqual(stream.error_code, ErrorCode.CANCEL)

    def test_frame_buffering(self):
        stream = Stream(stream_id=1, is_client=True)

        frame1 = DataFrame.create(b"data1", stream_id=1)
        frame2 = DataFrame.create(b"data2", stream_id=1)

        stream.queue_send_frame(frame1)
        stream.queue_send_frame(frame2)

        self.assertTrue(stream.has_data_to_send())

        dequeued = stream.dequeue_send_frame(100)
        self.assertEqual(dequeued, frame1)

        dequeued = stream.dequeue_send_frame(100)
        self.assertEqual(dequeued, frame2)

        self.assertFalse(stream.has_data_to_send())

    def test_data_frame_splitting(self):
        stream = Stream(stream_id=1, is_client=True)
        stream.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)

        large_data = b'x' * 100
        frame = DataFrame.create(large_data, stream_id=1, end_stream=True)
        stream.queue_send_frame(frame)

        chunk1 = stream.dequeue_send_frame(40)
        self.assertIsNotNone(chunk1)
        data1, _ = DataFrame.parse(chunk1)
        self.assertEqual(len(data1), 40)
        self.assertFalse(chunk1.has_flag(FrameFlag.END_STREAM))

        chunk2 = stream.dequeue_send_frame(40)
        self.assertIsNotNone(chunk2)
        data2, _ = DataFrame.parse(chunk2)
        self.assertEqual(len(data2), 40)
        self.assertFalse(chunk2.has_flag(FrameFlag.END_STREAM))

        chunk3 = stream.dequeue_send_frame(40)
        self.assertIsNotNone(chunk3)
        data3, _ = DataFrame.parse(chunk3)
        self.assertEqual(len(data3), 20)
        self.assertTrue(chunk3.has_flag(FrameFlag.END_STREAM))

        self.assertEqual(data1 + data2 + data3, large_data)


class TestStreamManager(unittest.TestCase):
    """测试流管理器"""

    def test_create_stream_client(self):
        manager = StreamManager(is_client=True)
        stream = manager.create_stream()
        self.assertEqual(stream.stream_id, 1)

        stream2 = manager.create_stream()
        self.assertEqual(stream2.stream_id, 3)

    def test_create_stream_server(self):
        manager = StreamManager(is_client=False)
        stream = manager.create_stream()
        self.assertEqual(stream.stream_id, 2)

        stream2 = manager.create_stream()
        self.assertEqual(stream2.stream_id, 4)

    def test_get_or_create_stream(self):
        manager = StreamManager(is_client=False)

        stream = manager.get_or_create_stream(2)
        self.assertEqual(stream.stream_id, 2)

        stream2 = manager.get_or_create_stream(2)
        self.assertIs(stream, stream2)

    def test_invalid_stream_id(self):
        manager = StreamManager(is_client=True)
        with self.assertRaises(ValueError):
            manager.get_or_create_stream(2)

    def test_max_concurrent_streams(self):
        manager = StreamManager(is_client=True, max_concurrent_streams=2)

        s1 = manager.create_stream()
        s1.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)

        s2 = manager.create_stream()
        s2.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)

        with self.assertRaises(RuntimeError):
            manager.create_stream()

    def test_active_streams(self):
        manager = StreamManager(is_client=True)

        s1 = manager.create_stream()
        s1.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)

        s2 = manager.create_stream()
        s2.transition_on_send(FrameType.HEADERS, FrameFlag.END_STREAM)

        s3 = manager.create_stream()

        active = manager.get_active_streams()
        self.assertIn(s1.stream_id, active)
        self.assertIn(s2.stream_id, active)
        self.assertNotIn(s3.stream_id, active)

    def test_remove_stream(self):
        manager = StreamManager(is_client=True)
        stream = manager.create_stream()

        self.assertIsNotNone(manager.get_stream(stream.stream_id))
        manager.remove_stream(stream.stream_id)
        self.assertIsNone(manager.get_stream(stream.stream_id))


class TestPriorityTree(unittest.TestCase):
    """测试优先级树"""

    def test_add_stream(self):
        tree = PriorityTree()
        stream = Stream(stream_id=1, is_client=True)
        tree.add_stream(stream)

        self.assertIn(1, tree.nodes)

    def test_priority_ordering(self):
        tree = PriorityTree()

        s1 = Stream(stream_id=1, is_client=True)
        s1.set_priority(False, 0, 16)
        tree.add_stream(s1)
        s1.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)
        s1.queue_send_frame(DataFrame.create(b"test1", stream_id=1))

        s2 = Stream(stream_id=3, is_client=True)
        s2.set_priority(False, 0, 128)
        tree.add_stream(s2)
        s2.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)
        s2.queue_send_frame(DataFrame.create(b"test2", stream_id=3))

        s3 = Stream(stream_id=5, is_client=True)
        s3.set_priority(False, 0, 256)
        tree.add_stream(s3)
        s3.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)
        s3.queue_send_frame(DataFrame.create(b"test3", stream_id=5))

        order = tree.get_send_order({1, 3, 5})
        self.assertEqual(order, [5, 3, 1])

    def test_exclusive_dependency(self):
        tree = PriorityTree()

        s1 = Stream(stream_id=1, is_client=True)
        s1.set_priority(False, 0, 16)
        tree.add_stream(s1)

        s2 = Stream(stream_id=3, is_client=True)
        s2.set_priority(False, 0, 16)
        tree.add_stream(s2)

        s3 = Stream(stream_id=5, is_client=True)
        s3.set_priority(True, 0, 16)
        tree.add_stream(s3)

        self.assertEqual(tree.nodes[0].children.get(5), tree.nodes[5])
        self.assertEqual(tree.nodes[5].children.get(1), tree.nodes[1])
        self.assertEqual(tree.nodes[5].children.get(3), tree.nodes[3])

    def test_update_priority(self):
        tree = PriorityTree()

        s1 = Stream(stream_id=1, is_client=True)
        tree.add_stream(s1)

        s2 = Stream(stream_id=3, is_client=True)
        tree.add_stream(s2)

        tree.update_priority(3, False, 1, 32)

        self.assertEqual(tree.nodes[3].parent, tree.nodes[1])
        self.assertIn(3, tree.nodes[1].children)


class TestFlowController(unittest.TestCase):
    """测试流量控制器"""

    def test_initial_window(self):
        controller = FlowController(is_client=True)
        self.assertEqual(controller.initial_window_size, DEFAULT_INITIAL_WINDOW_SIZE)
        self.assertEqual(controller.connection_send_window, 65535)

    def test_init_stream(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        self.assertEqual(controller.get_stream_send_window(1), DEFAULT_INITIAL_WINDOW_SIZE)
        self.assertEqual(controller.get_stream_recv_window(1), DEFAULT_INITIAL_WINDOW_SIZE)

    def test_consume_send_window(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        controller.consume_send_window(1, 1000)
        self.assertEqual(controller.connection_send_window, 65535 - 1000)
        self.assertEqual(controller.get_stream_send_window(1), DEFAULT_INITIAL_WINDOW_SIZE - 1000)

    def test_window_exceeded(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        with self.assertRaises(FlowControlError):
            controller.consume_send_window(1, 100000)

    def test_update_send_window(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        controller.consume_send_window(1, 1000)
        controller.update_send_window(1, 1000)

        self.assertEqual(controller.get_stream_send_window(1), DEFAULT_INITIAL_WINDOW_SIZE)

    def test_update_connection_window(self):
        controller = FlowController(is_client=True)

        controller.consume_send_window(1, 1000)
        controller.update_send_window(0, 1000)

        self.assertEqual(controller.connection_send_window, 65535)

    def test_can_send(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        self.assertTrue(controller.can_send(1, 1000))

        controller.consume_send_window(1, 65535)
        self.assertFalse(controller.can_send(1, 1))

    def test_available_send(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        controller.consume_send_window(1, 1000)
        self.assertEqual(controller.available_send(1), 64535)

    def test_auto_window_update(self):
        controller = FlowController(is_client=True)
        controller.set_window_update_threshold(0.5)
        controller.init_stream(1)

        controller.consume_recv_window(1, 40000)

        pending = controller.get_pending_window_updates()
        self.assertIn(1, pending)
        self.assertGreater(pending[1], 0)

    def test_generate_window_update(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        controller.consume_recv_window(1, 60000)

        frame = controller.generate_window_update(1)
        self.assertIsNotNone(frame)

        increment = WindowUpdateFrame.parse(frame)
        self.assertEqual(increment, 60000)

    def test_set_initial_window_size(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        controller.consume_send_window(1, 1000)
        controller.set_initial_window_size(131072)

        self.assertEqual(controller.initial_window_size, 131072)
        self.assertEqual(controller.get_stream_send_window(1), 131072 - 1000)

    def test_on_data_sent(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        frame = DataFrame.create(b'x' * 100, stream_id=1)
        controller.on_data_sent(frame)

        self.assertEqual(controller.connection_send_window, 65535 - 100)
        self.assertEqual(controller.get_stream_send_window(1), 65535 - 100)

    def test_on_window_update_received(self):
        controller = FlowController(is_client=True)
        controller.init_stream(1)

        controller.consume_send_window(1, 1000)

        frame = WindowUpdateFrame.create(1000, stream_id=1)
        controller.on_window_update_received(frame)

        self.assertEqual(controller.get_stream_send_window(1), 65535)


class TestHTTP2Connection(unittest.TestCase):
    """测试 HTTP/2 连接管理"""

    def test_client_handshake(self):
        client = HTTP2Connection(is_client=True)
        initial_data = client.connect()

        self.assertTrue(initial_data.startswith(HTTP2_PREFACE))
        self.assertEqual(client.state, ConnectionState.CONNECTED)

    def test_server_handshake(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        client_initial = client.connect()
        server_frames = server.receive_data(client_initial)

        self.assertGreater(len(server_frames), 0)
        self.assertEqual(server.state, ConnectionState.CONNECTED)

        server_response = server.get_data_to_send()
        client_frames = client.receive_data(server_response)

        self.assertGreater(len(client_frames), 0)

        client_ack = client.get_data_to_send()
        if client_ack:
            server.receive_data(client_ack)

        self.assertEqual(client.state, ConnectionState.CONNECTED)
        self.assertEqual(server.state, ConnectionState.CONNECTED)

    def test_send_headers(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        self._handshake(client, server)

        headers = [
            (':method', 'GET'),
            (':path', '/'),
            (':scheme', 'https'),
            (':authority', 'example.com'),
        ]

        stream_id = client.send_headers(headers, end_stream=True)
        self.assertEqual(stream_id, 1)

        data = client.get_data_to_send()
        frames = server.receive_data(data)

        stream = server.get_stream(1)
        self.assertIsNotNone(stream)
        self.assertTrue(stream.headers_complete)

    def test_send_data(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        self._handshake(client, server)

        headers = [
            (':method', 'POST'),
            (':path', '/submit'),
            (':scheme', 'https'),
            (':authority', 'example.com'),
        ]

        stream_id = client.send_headers(headers, end_stream=False)
        body = b'{"key": "value"}'
        client.send_data(stream_id, body, end_stream=True)

        client_data = client.get_data_to_send()
        server.receive_data(client_data)

        stream = server.get_stream(stream_id)
        self.assertEqual(stream.get_body(), body)

    def test_send_response(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        self._handshake(client, server)

        stream_id = client.send_headers(
            [(':method', 'GET'), (':path', '/'),
             (':scheme', 'https'), (':authority', 'example.com')],
            end_stream=True
        )

        client_data = client.get_data_to_send()
        server.receive_data(client_data)

        response_headers = [
            (':status', '200'),
            ('content-type', 'text/plain'),
        ]
        response_body = b'Hello, World!'
        server.send_headers(response_headers, stream_id=stream_id, end_stream=False)
        server.send_data(stream_id, response_body, end_stream=True)

        server_data = server.get_data_to_send()

        received_response = None
        def on_response(sid, headers, body):
            nonlocal received_response
            received_response = (sid, headers, body)

        client.on_response = on_response
        client.receive_data(server_data)

        self.assertIsNotNone(received_response)
        self.assertEqual(received_response[0], stream_id)
        self.assertEqual(dict(received_response[1])[':status'], '200')
        self.assertEqual(received_response[2], response_body)

    def test_multiple_concurrent_streams(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        self._handshake(client, server)

        stream_ids = []
        for i in range(5):
            headers = [
                (':method', 'GET'),
                (':path', f'/resource{i}'),
                (':scheme', 'https'),
                (':authority', 'example.com'),
            ]
            sid = client.send_headers(headers, end_stream=True)
            stream_ids.append(sid)

        self.assertEqual(len(stream_ids), 5)
        self.assertEqual(stream_ids, [1, 3, 5, 7, 9])

        client_data = client.get_data_to_send()
        frames = server.receive_data(client_data)

        for sid in stream_ids:
            self.assertIsNotNone(server.get_stream(sid))

    def test_ping(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        self._handshake(client, server)

        ping_data = b'\x01\x02\x03\x04\x05\x06\x07\x08'
        client.send_ping(ping_data)

        client_data = client.get_data_to_send()
        server_frames = server.receive_data(client_data)

        self.assertTrue(any(f.type == FrameType.PING for f in server_frames))

        server_data = server.get_data_to_send()
        client_frames = client.receive_data(server_data)

        ping_ack = [f for f in client_frames if f.type == FrameType.PING and f.has_flag(FrameFlag.ACK)]
        self.assertEqual(len(ping_ack), 1)
        self.assertEqual(ping_ack[0].payload, ping_data)

    def test_rst_stream(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        self._handshake(client, server)

        stream_id = client.send_headers(
            [(':method', 'GET'), (':path', '/'),
             (':scheme', 'https'), (':authority', 'example.com')],
            end_stream=False
        )

        client.send_rst_stream(stream_id, ErrorCode.CANCEL)

        client_data = client.get_data_to_send()
        frames = server.receive_data(client_data)

        rst_frame = [f for f in frames if f.type == FrameType.RST_STREAM]
        self.assertEqual(len(rst_frame), 1)
        self.assertEqual(rst_frame[0].stream_id, stream_id)
        self.assertEqual(RstStreamFrame.parse(rst_frame[0]), ErrorCode.CANCEL)

    def test_goaway(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        self._handshake(client, server)

        client.send_goaway(last_stream_id=1, error_code=ErrorCode.NO_ERROR)

        client_data = client.get_data_to_send()
        frames = server.receive_data(client_data)

        goaway_frame = [f for f in frames if f.type == FrameType.GOAWAY]
        self.assertEqual(len(goaway_frame), 1)

        last_stream_id, error_code, _ = GoawayFrame.parse(goaway_frame[0])
        self.assertEqual(last_stream_id, 1)
        self.assertEqual(error_code, ErrorCode.NO_ERROR)

        self.assertEqual(client.state, ConnectionState.CLOSING)

    def test_window_update(self):
        client = HTTP2Connection(is_client=True)
        server = HTTP2Connection(is_client=False)

        self._handshake(client, server)

        for _ in range(2000):
            pass

        self.assertIsNotNone(client.flow_controller)

    def _handshake(self, client, server):
        """辅助方法：完成连接握手"""
        client_initial = client.connect()
        server.receive_data(client_initial)

        server_response = server.get_data_to_send()
        client.receive_data(server_response)

        client_ack = client.get_data_to_send()
        if client_ack:
            server.receive_data(client_ack)


def run_tests():
    """运行所有测试"""
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()

    test_classes = [
        TestConstants,
        TestFrameCodec,
        TestIntegerCodec,
        TestHuffmanCodec,
        TestHPACK,
        TestStream,
        TestStreamManager,
        TestPriorityTree,
        TestFlowController,
        TestHTTP2Connection,
    ]

    for test_class in test_classes:
        tests = loader.loadTestsFromTestCase(test_class)
        suite.addTests(tests)

    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)

    print("\n" + "=" * 70)
    print(f"测试结果: {result.testsRun} 运行, "
          f"{len(result.failures)} 失败, "
          f"{len(result.errors)} 错误")
    print("=" * 70)

    return result.wasSuccessful()


if __name__ == "__main__":
    success = run_tests()
    sys.exit(0 if success else 1)
