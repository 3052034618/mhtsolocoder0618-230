#!/usr/bin/env python3
"""
HTTP/2 协议栈 - 主入口与示例
================================

本模块提供 HTTP/2 协议栈的使用示例，展示如何使用各个模块。
"""

import sys
import time
from typing import List, Tuple

from constants import (
    HTTP2_PREFACE, FrameType, FrameFlag,
    StreamState, ErrorCode, SettingType
)
from frames import (
    Frame, FrameCodec,
    DataFrame, HeadersFrame, SettingsFrame,
    PingFrame, WindowUpdateFrame
)
from hpack import HPACKEncoder, HPACKDecoder, IntegerCodec, HuffmanCodec
from streams import StreamManager, Stream, PriorityTree
from flow_control import FlowController
from connection import HTTP2Connection, ConnectionState


def simulate_connection():
    """模拟客户端与服务器之间的 HTTP/2 连接"""

    print("=" * 70)
    print("HTTP/2 协议栈 - 连接模拟示例")
    print("=" * 70)

    client_conn = HTTP2Connection(is_client=True)
    server_conn = HTTP2Connection(is_client=False)

    print("\n1. 建立连接握手")
    print("-" * 70)

    client_initial = client_conn.connect()
    print(f"客户端发送: {len(client_initial)} bytes (Preface + SETTINGS)")

    server_frames = server_conn.receive_data(client_initial)
    print(f"服务器接收并处理了 {len(server_frames)} 帧")
    for f in server_frames:
        print(f"  - {f}")

    server_initial = server_conn.get_data_to_send()
    print(f"服务器响应: {len(server_initial)} bytes (SETTINGS + SETTINGS ACK)")

    client_frames = client_conn.receive_data(server_initial)
    print(f"客户端接收并处理了 {len(client_frames)} 帧")
    for f in client_frames:
        print(f"  - {f}")

    client_ack = client_conn.get_data_to_send()
    if client_ack:
        server_frames = server_conn.receive_data(client_ack)
        print(f"客户端发送 SETTINGS ACK")
        print(f"服务器处理了 {len(server_frames)} 帧")

    print(f"\n客户端状态: {client_conn.state}")
    print(f"服务器状态: {server_conn.state}")

    print("\n2. 发送多个并发请求 (多路复用演示)")
    print("-" * 70)

    requests = [
        [(":method", "GET"), (":path", "/index.html"), (":scheme", "https"), (":authority", "example.com")],
        [(":method", "GET"), (":path", "/api/data"), (":scheme", "https"), (":authority", "example.com"), ("accept", "application/json")],
        [(":method", "POST"), (":path", "/api/submit"), (":scheme", "https"), (":authority", "example.com"), ("content-type", "application/json")],
    ]

    stream_ids = []
    for i, headers in enumerate(requests):
        stream_id = client_conn.send_headers(headers, end_stream=(i != 2))
        stream_ids.append(stream_id)
        print(f"客户端: 发送请求 {i+1} 在流 {stream_id}")

        if i == 2:
            post_data = b'{"key": "value", "data": [1, 2, 3]}'
            client_conn.send_data(stream_id, post_data, end_stream=True)
            print(f"客户端: 在流 {stream_id} 发送 POST 数据 ({len(post_data)} bytes)")

    print(f"\n客户端活跃流: {[s.stream_id for s in client_conn.get_all_streams() if not s.is_closed]}")

    client_data = client_conn.get_data_to_send()
    print(f"\n客户端发送帧数据: {len(client_data)} bytes")

    frames = server_conn.receive_data(client_data)
    print(f"服务器接收并处理了 {len(frames)} 帧:")
    for f in frames:
        print(f"  - {f}")

    print("\n3. 服务器发送响应")
    print("-" * 70)

    responses = [
        ([(":status", "200"), ("content-type", "text/html"), ("content-length", "13")], b"<h1>Hello</h1>"),
        ([(":status", "200"), ("content-type", "application/json"), ("content-length", "19")], b'{"result": "success"}'),
        ([(":status", "201"), ("content-type", "application/json"), ("content-length", "16")], b'{"id": 123, "ok": true}'),
    ]

    for i, stream_id in enumerate(stream_ids):
        headers, body = responses[i]
        print(f"服务器: 发送响应到流 {stream_id}")
        server_conn.send_headers(headers, stream_id=stream_id, end_stream=not body)
        if body:
            server_conn.send_data(stream_id, body, end_stream=True)

    server_data = server_conn.get_data_to_send()
    print(f"\n服务器发送帧数据: {len(server_data)} bytes")

    def handle_response(stream_id, headers, body):
        print(f"  -> 客户端收到响应: 流={stream_id}, 状态={dict(headers).get(':status')}, 数据={body.decode()[:50]}...")

    client_conn.on_response = handle_response

    client_frames = client_conn.receive_data(server_data)
    print(f"\n客户端接收并处理了 {len(client_frames)} 帧:")
    for f in client_frames:
        print(f"  - {f}")

    print("\n4. 流状态检查")
    print("-" * 70)
    for stream in client_conn.get_all_streams():
        print(f"流 {stream.stream_id}: 状态={stream.state.name}, "
              f"发送窗口={stream.send_window}, 接收窗口={stream.recv_window}")

    print("\n5. 优先级演示")
    print("-" * 70)

    high_priority_stream = client_conn.send_headers(
        [(":method", "GET"), (":path", "/high-priority"),
         (":scheme", "https"), (":authority", "example.com")],
        end_stream=True,
        exclusive=False,
        stream_dependency=0,
        weight=256
    )
    print(f"创建高优先级流 {high_priority_stream}, 权重=256")

    low_priority_stream = client_conn.send_headers(
        [(":method", "GET"), (":path", "/low-priority"),
         (":scheme", "https"), (":authority", "example.com")],
        end_stream=True,
        exclusive=False,
        stream_dependency=0,
        weight=16
    )
    print(f"创建低优先级流 {low_priority_stream}, 权重=16")

    send_order = client_conn.stream_manager.get_send_order()
    print(f"发送顺序 (按优先级): {send_order}")

    print("\n6. 流量控制演示")
    print("-" * 70)

    print(f"连接级发送窗口: {client_conn.flow_controller.connection_send_window}")
    print(f"连接级接收窗口: {client_conn.flow_controller.connection_recv_window}")
    for stream_id in stream_ids:
        print(f"流 {stream_id} 发送窗口: {client_conn.flow_controller.get_stream_send_window(stream_id)}")
        print(f"流 {stream_id} 接收窗口: {client_conn.flow_controller.get_stream_recv_window(stream_id)}")

    print("\n7. 关闭连接")
    print("-" * 70)

    client_conn.send_goaway(error_code=ErrorCode.NO_ERROR, debug_data=b"Graceful shutdown")
    print("客户端发送 GOAWAY")

    goaway_data = client_conn.get_data_to_send()
    server_frames = server_conn.receive_data(goaway_data)
    print(f"服务器处理了 {len(server_frames)} 帧")

    server_conn.send_goaway(error_code=ErrorCode.NO_ERROR)
    print("服务器发送 GOAWAY")

    final_data = server_conn.get_data_to_send()
    client_conn.receive_data(final_data)

    print(f"\n客户端状态: {client_conn.state}")
    print(f"服务器状态: {server_conn.state}")

    print("\n" + "=" * 70)
    print("模拟完成!")
    print("=" * 70)


def hpack_demo():
    """演示 HPACK 头部压缩"""

    print("\n" + "=" * 70)
    print("HPACK 头部压缩演示")
    print("=" * 70)

    encoder = HPACKEncoder()
    decoder = HPACKDecoder()

    headers_list = [
        [(":method", "GET"), (":path", "/"), (":scheme", "https"), (":authority", "example.com"), ("accept", "text/html")],
        [(":method", "GET"), (":path", "/style.css"), (":scheme", "https"), (":authority", "example.com"), ("accept", "text/css")],
        [(":method", "GET"), (":path", "/script.js"), (":scheme", "https"), (":authority", "example.com"), ("accept", "application/javascript")],
    ]

    original_total = 0
    compressed_total = 0

    for i, headers in enumerate(headers_list):
        original_size = sum(len(n) + len(v) + 32 for n, v in headers)
        original_total += original_size

        encoded = encoder.encode(headers)
        compressed_total += len(encoded)

        decoded = decoder.decode(encoded)

        print(f"\n请求 {i+1}:")
        print(f"  原始大小: {original_size} bytes")
        print(f"  压缩后大小: {len(encoded)} bytes")
        print(f"  压缩率: {(1 - len(encoded)/original_size)*100:.1f}%")
        print(f"  动态表条目数: {encoder.dynamic_table.length}")
        print(f"  动态表大小: {encoder.dynamic_table.current_size}/{encoder.dynamic_table.max_size}")

        print(f"  头部:")
        for name, value in decoded:
            print(f"    {name}: {value}")

    print(f"\n总计: 原始={original_total} bytes, 压缩后={compressed_total} bytes, "
          f"总体压缩率={(1 - compressed_total/original_total)*100:.1f}%")


def frame_demo():
    """演示帧编解码"""

    print("\n" + "=" * 70)
    print("帧编解码演示")
    print("=" * 70)

    print("\n1. DATA 帧")
    data_frame = DataFrame.create(b"Hello, HTTP/2!", stream_id=1, end_stream=True)
    encoded = FrameCodec.encode(data_frame)
    print(f"  编码后: {len(encoded)} bytes")
    print(f"  十六进制: {encoded.hex()}")

    decoded, consumed = FrameCodec.decode(encoded)
    parsed_data, padding = DataFrame.parse(decoded)
    print(f"  解码后: type={decoded.type.name}, flags={decoded.flags:#x}, stream_id={decoded.stream_id}")
    print(f"  数据: {parsed_data}")
    print(f"  END_STREAM: {decoded.has_flag(FrameFlag.END_STREAM)}")

    print("\n2. HEADERS 帧 (带优先级)")
    headers_data = b"\x82\x86\x84\x41\x8b\x0f\x65\x78\x61\x6d\x70\x6c\x65\x2e\x63\x6f\x6d"
    headers_frame = HeadersFrame.create(
        headers_data, stream_id=1, end_stream=True, end_headers=True,
        exclusive=False, stream_dependency=0, weight=16
    )
    encoded = FrameCodec.encode(headers_frame)
    print(f"  编码后: {len(encoded)} bytes")
    print(f"  十六进制: {encoded.hex()}")

    decoded, consumed = FrameCodec.decode(encoded)
    parsed = HeadersFrame.parse(decoded)
    print(f"  解码后: type={decoded.type.name}, flags={decoded.flags:#x}, stream_id={decoded.stream_id}")
    print(f"  优先级: exclusive={parsed['exclusive']}, dependency={parsed['stream_dependency']}, weight={parsed['weight']}")
    print(f"  头部片段长度: {len(parsed['header_block_fragment'])} bytes")

    print("\n3. SETTINGS 帧")
    settings = {
        SettingType.HEADER_TABLE_SIZE: 4096,
        SettingType.MAX_CONCURRENT_STREAMS: 100,
        SettingType.INITIAL_WINDOW_SIZE: 65535,
    }
    settings_frame = SettingsFrame.create(settings)
    encoded = FrameCodec.encode(settings_frame)
    print(f"  编码后: {len(encoded)} bytes")
    print(f"  十六进制: {encoded.hex()}")

    decoded, consumed = FrameCodec.decode(encoded)
    parsed_settings = SettingsFrame.parse(decoded)
    print(f"  解码后: type={decoded.type.name}, flags={decoded.flags:#x}, stream_id={decoded.stream_id}")
    print(f"  设置:")
    for k, v in parsed_settings.items():
        print(f"    {k.name}: {v}")

    print("\n4. WINDOW_UPDATE 帧")
    window_frame = WindowUpdateFrame.create(65535, stream_id=1)
    encoded = FrameCodec.encode(window_frame)
    print(f"  编码后: {len(encoded)} bytes")
    print(f"  十六进制: {encoded.hex()}")

    decoded, consumed = FrameCodec.decode(encoded)
    increment = WindowUpdateFrame.parse(decoded)
    print(f"  解码后: type={decoded.type.name}, stream_id={decoded.stream_id}")
    print(f"  窗口增量: {increment}")


def stream_state_demo():
    """演示流状态机"""

    print("\n" + "=" * 70)
    print("流状态机演示")
    print("=" * 70)

    stream = Stream(stream_id=1, is_client=True)
    print(f"初始状态: {stream.state.name}")

    print("\n发送 HEADERS (END_STREAM=true):")
    stream.transition_on_send(FrameType.HEADERS, FrameFlag.END_STREAM)
    print(f"新状态: {stream.state.name} (HALF_CLOSED_LOCAL)")
    print(f"是否可以发送: {stream.can_send}")
    print(f"是否可以接收: {stream.can_receive}")

    print("\n接收 HEADERS (END_STREAM=true):")
    stream.transition_on_recv(FrameType.HEADERS, FrameFlag.END_STREAM)
    print(f"新状态: {stream.state.name} (CLOSED)")
    print(f"是否关闭: {stream.is_closed}")

    print("\n演示完整的请求-响应周期:")
    stream2 = Stream(stream_id=3, is_client=True)
    print(f"\n流 {stream2.stream_id} 初始: {stream2.state.name}")

    stream2.transition_on_send(FrameType.HEADERS, FrameFlag.NONE)
    print(f"发送 HEADERS 后: {stream2.state.name}")
    print(f"  可以发送: {stream2.can_send}, 可以接收: {stream2.can_receive}")

    stream2.transition_on_send(FrameType.DATA, FrameFlag.END_STREAM)
    print(f"发送 DATA(END_STREAM) 后: {stream2.state.name}")
    print(f"  可以发送: {stream2.can_send}, 可以接收: {stream2.can_receive}")

    stream2.transition_on_recv(FrameType.HEADERS, FrameFlag.NONE)
    print(f"接收 HEADERS 后: {stream2.state.name}")

    stream2.transition_on_recv(FrameType.DATA, FrameFlag.END_STREAM)
    print(f"接收 DATA(END_STREAM) 后: {stream2.state.name}")
    print(f"  流已关闭: {stream2.is_closed}")


def main():
    print("\nHTTP/2 协议栈 - 完整实现")
    print("=" * 70)
    print("模块结构:")
    print("  1. constants.py    - 协议常量定义")
    print("  2. frames.py       - 帧编解码 (10种帧类型)")
    print("  3. hpack.py        - HPACK 头部压缩 (静态表/动态表/霍夫曼)")
    print("  4. streams.py      - 流管理与状态机 + 优先级树")
    print("  5. flow_control.py - 流量控制 (连接级+流级)")
    print("  6. connection.py   - 连接管理 (协调所有模块)")
    print("  7. main.py         - 示例与演示")
    print("  8. tests.py        - 单元测试")

    if len(sys.argv) > 1:
        demo = sys.argv[1]
        if demo == 'connection':
            simulate_connection()
        elif demo == 'hpack':
            hpack_demo()
        elif demo == 'frame':
            frame_demo()
        elif demo == 'stream':
            stream_state_demo()
        else:
            print(f"未知演示: {demo}")
            print("可用演示: connection, hpack, frame, stream")
    else:
        print("\n运行所有演示...")
        frame_demo()
        hpack_demo()
        stream_state_demo()
        simulate_connection()


if __name__ == "__main__":
    main()
