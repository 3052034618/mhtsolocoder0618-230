import sys
import struct
import time
from typing import List, Tuple, Dict, Optional
from collections import deque

from constants import FrameType, FrameFlag, ErrorCode, HTTP2_PREFACE, FRAME_HEADER_LEN
from frames import Frame, FrameCodec, DataFrame, HeadersFrame, RstStreamFrame
from connection import HTTP2Connection
from streams import Stream


def process_all_outgoing(conn: HTTP2Connection) -> bytes:
    data = bytearray()
    while conn._send_queue:
        frame = conn._send_queue.popleft()
        data.extend(FrameCodec.encode(frame))
    return bytes(data)


def transfer_data(from_conn: HTTP2Connection, to_conn: HTTP2Connection) -> bytes:
    data = process_all_outgoing(from_conn)
    if data:
        to_conn.receive_data(data)
    return data


def simulate_handshake(client: HTTP2Connection, server: HTTP2Connection) -> None:
    print("\n=== Handshake ===")

    client_data = client.connect()
    print(f"Client sends preface + SETTINGS: {len(client_data)} bytes")

    server.receive_data(client_data)
    server_data = process_all_outgoing(server)
    print(f"Server sends SETTINGS: {len(server_data)} bytes")

    client.receive_data(server_data)
    client_ack = process_all_outgoing(client)
    if client_ack:
        print(f"Client sends ACK: {len(client_ack)} bytes")
        server.receive_data(client_ack)

    print("=== Handshake complete ===\n")


def test_1_odd_stream_request() -> bool:
    """要求1: 客户端发普通GET到流1,服务端正常收到请求头并创建对应流"""
    print("\n" + "=" * 60)
    print("TEST 1: 奇数流请求 (客户端流1 GET请求)")
    print("=" * 60)

    client_conn = HTTP2Connection(is_client=True)
    server_conn = HTTP2Connection(is_client=False)

    try:
        simulate_handshake(client_conn, server_conn)

        streams_created = []
        def on_stream_created(stream):
            streams_created.append(stream.stream_id)
            print(f"  Server created stream: {stream.stream_id}")
        server_conn.on_stream_created = on_stream_created

        stream_id = client_conn.send_headers([
            (':method', 'GET'),
            (':path', '/'),
            (':authority', 'example.com'),
            (':scheme', 'http')
        ], stream_id=1, end_stream=True)

        print(f"\nClient sends GET on stream {stream_id}")
        assert stream_id == 1, f"Expected stream 1, got {stream_id}"

        client_data = process_all_outgoing(client_conn)
        server_conn.receive_data(client_data)

        print(f"\nServer streams created: {streams_created}")
        assert 1 in streams_created, "Server should have created stream 1"

        stream = server_conn.stream_manager.get_stream(1)
        assert stream is not None, "Stream 1 should exist on server"
        assert stream.headers_complete, "Stream headers should be complete"

        headers = stream.get_headers()
        print(f"Server received headers: {headers}")
        assert (':method', 'GET') in headers, "Should have GET method"

        print("\n✅ TEST 1 PASSED: 奇数流请求正常处理")
        return True
    except Exception as e:
        print(f"\n❌ TEST 1 FAILED: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_2_get_post_response() -> bool:
    """要求2: GET和POST请求都能拿到响应头、状态码和完整body"""
    print("\n" + "=" * 60)
    print("TEST 2: GET和POST请求响应回调")
    print("=" * 60)

    client_conn = HTTP2Connection(is_client=True)
    server_conn = HTTP2Connection(is_client=False)

    responses = {}
    def on_response(stream_id, headers, body):
        responses[stream_id] = (headers, body)
        print(f"  ✅ on_response called for stream {stream_id}")
    client_conn.on_response = on_response

    try:
        simulate_handshake(client_conn, server_conn)

        print("\n--- Part A: GET Request ---")
        get_stream_id = client_conn.send_headers([
            (':method', 'GET'),
            (':path', '/index.html'),
            (':authority', 'example.com'),
            (':scheme', 'http')
        ], stream_id=1, end_stream=True)

        client_data = process_all_outgoing(client_conn)
        server_conn.receive_data(client_data)

        response_body = b"<html><body>Hello World</body></html>"
        server_conn.send_headers([
            (':status', '200'),
            ('content-type', 'text/html'),
            ('content-length', str(len(response_body)))
        ], stream_id=1, end_stream=False)
        server_conn.send_data(1, response_body, end_stream=True)

        server_data = process_all_outgoing(server_conn)
        client_conn.receive_data(server_data)

        flow_data = process_all_outgoing(client_conn)
        if flow_data:
            server_conn.receive_data(flow_data)

        assert 1 in responses, f"Client should have response for stream 1, got {responses.keys()}"
        get_headers, get_body = responses[1]
        print(f"GET Response headers: {get_headers}")
        print(f"GET Response body: {get_body}")

        status_codes = [v for k, v in get_headers if k == ':status']
        assert status_codes == ['200'], f"Expected status 200, got {status_codes}"
        assert get_body == response_body, f"Body mismatch: {get_body} != {response_body}"

        print("\n--- Part B: POST Request ---")
        responses.clear()
        post_body = b'{"key": "value"}'
        post_stream_id = client_conn.send_headers([
            (':method', 'POST'),
            (':path', '/api/submit'),
            (':authority', 'example.com'),
            (':scheme', 'http'),
            ('content-type', 'application/json'),
            ('content-length', str(len(post_body)))
        ], stream_id=3, end_stream=False)
        client_conn.send_data(3, post_body, end_stream=True)

        client_data = process_all_outgoing(client_conn)
        server_conn.receive_data(client_data)

        post_stream = server_conn.stream_manager.get_stream(3)
        assert post_stream is not None, "Stream 3 should exist"
        assert post_stream.get_body() == post_body, f"POST body mismatch: {post_stream.get_body()} != {post_body}"

        post_response_body = b'{"success": true}'
        server_conn.send_headers([
            (':status', '201'),
            ('content-type', 'application/json'),
            ('content-length', str(len(post_response_body)))
        ], stream_id=3, end_stream=False)
        server_conn.send_data(3, post_response_body, end_stream=True)

        server_data = process_all_outgoing(server_conn)
        client_conn.receive_data(server_data)

        flow_data = process_all_outgoing(client_conn)
        if flow_data:
            server_conn.receive_data(flow_data)

        assert 3 in responses, f"Client should have response for stream 3"
        post_resp_headers, post_resp_body = responses[3]
        print(f"POST Response headers: {post_resp_headers}")
        print(f"POST Response body: {post_resp_body}")

        post_status = [v for k, v in post_resp_headers if k == ':status']
        assert post_status == ['201'], f"Expected status 201, got {post_status}"
        assert post_resp_body == post_response_body, f"POST response body mismatch"

        print("\n✅ TEST 2 PASSED: GET和POST请求都能正常拿到响应")
        return True
    except Exception as e:
        print(f"\n❌ TEST 2 FAILED: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_3_error_handling() -> bool:
    """要求3: 非法流或错误帧时稳定返回GOAWAY或RST_STREAM,进程不挂死"""
    print("\n" + "=" * 60)
    print("TEST 3: 错误处理 (GOAWAY/RST_STREAM)")
    print("=" * 60)

    try:
        print("\n--- Part A: 无效流ID (偶数流用于客户端) ---")
        client_conn = HTTP2Connection(is_client=True)
        server_conn = HTTP2Connection(is_client=False)
        simulate_handshake(client_conn, server_conn)

        try:
            client_conn.send_headers([
                (':method', 'GET'),
                (':path', '/'),
            ], stream_id=2, end_stream=True)
            print("❌ Should have raised error for even stream ID on client")
            return False
        except ValueError as e:
            print(f"✅ Correctly rejected even stream ID: {e}")

        print("\n--- Part B: 无效帧类型 ---")
        client_conn2 = HTTP2Connection(is_client=True)
        server_conn2 = HTTP2Connection(is_client=False)

        errors = []
        def on_error(err_code, msg):
            errors.append((err_code, msg))
            print(f"  ⚠️  Error: {err_code.name}: {msg}")
        server_conn2.on_connection_error = on_error

        simulate_handshake(client_conn2, server_conn2)

        bad_frame_bytes = struct.pack(">HBBBI", 0, 0, 0xFF, 0, 0)
        print(f"Sending bad frame type: {bad_frame_bytes.hex()}")
        server_conn2.receive_data(bad_frame_bytes)

        server_out = process_all_outgoing(server_conn2)
        has_goaway = b'\x00\x00\x08\x07' in server_out  # GOAWAY frame header
        print(f"Server sent GOAWAY: {has_goaway}")
        assert has_goaway or errors, "Should send GOAWAY for invalid frame type"

        print("\n--- Part C: 流0发送DATA帧 ---")
        client_conn3 = HTTP2Connection(is_client=True)
        server_conn3 = HTTP2Connection(is_client=False)

        errors3 = []
        server_conn3.on_connection_error = lambda ec, m: errors3.append((ec, m))
        simulate_handshake(client_conn3, server_conn3)

        bad_data_frame = DataFrame.create(b'bad data', stream_id=0)
        encoded_bad_data = FrameCodec.encode(bad_data_frame)
        print(f"Sending DATA frame on stream 0: {encoded_bad_data.hex()}")
        server_conn3.receive_data(encoded_bad_data)

        server3_out = process_all_outgoing(server_conn3)
        has_goaway = b'\x00\x00\x08\x07' in server3_out
        print(f"Server sent GOAWAY: {has_goaway}")
        assert has_goaway or errors3, "Should send GOAWAY for DATA on stream 0"

        print("\n--- Part D: 进程不挂死测试 ---")
        start_time = time.time()
        for i in range(10):
            c = HTTP2Connection(is_client=True)
            s = HTTP2Connection(is_client=False)
            simulate_handshake(c, s)
            for j in range(5):
                bad = struct.pack(">HBBBI", 0, 0, 0xFF, 0, 0)
                s.receive_data(bad)
                process_all_outgoing(s)

        elapsed = time.time() - start_time
        print(f"Completed in {elapsed:.2f} seconds")
        assert elapsed < 10.0, "Process should not hang"

        print("\n✅ TEST 3 PASSED: 错误处理正常,进程未挂死")
        return True
    except Exception as e:
        print(f"\n❌ TEST 3 FAILED: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_4_hpack_stability() -> bool:
    """要求4: 常见头部压缩解压稳定,编码后再解码完全一致"""
    print("\n" + "=" * 60)
    print("TEST 4: HPACK稳定性 (不使用霍夫曼)")
    print("=" * 60)

    from hpack import HPACKEncoder, HPACKDecoder

    try:
        encoder = HPACKEncoder(use_huffman=False)
        decoder = HPACKDecoder()

        test_cases = [
            [(':method', 'GET'), (':path', '/'), (':authority', 'example.com'), (':scheme', 'http')],
            [(':method', 'POST'), (':path', '/api/submit'), ('content-type', 'application/json')],
            [(':status', '200'), ('content-type', 'text/html'), ('content-length', '1234')],
            [(':method', 'GET'), (':path', '/index.html'), (':authority', 'example.com'), (':scheme', 'https')],
            [('accept', 'text/html,application/xhtml+xml,application/xml;q=0.9')],
            [('user-agent', 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)')],
            [('cookie', 'session=abc123; user=john')],
        ]

        all_passed = True
        for i, headers in enumerate(test_cases):
            print(f"\nTest {i+1}: {headers}")

            encoded = encoder.encode(headers)
            print(f"  Encoded: {encoded.hex()} (len={len(encoded)})")

            decoded = decoder.decode(encoded)
            print(f"  Decoded: {decoded}")

            match = decoded == headers
            print(f"  Match: {'✅' if match else '❌'}")

            if not match:
                all_passed = False
                print(f"  Expected: {headers}")
                print(f"  Got:      {decoded}")

        if all_passed:
            print("\n✅ TEST 4 PASSED: 所有常见头部编解码一致")
        else:
            print("\n❌ TEST 4 FAILED: 部分头部编解码不一致")

        return all_passed
    except Exception as e:
        print(f"\n❌ TEST 4 FAILED: {e}")
        import traceback
        traceback.print_exc()
        return False


def test_5_priority_scheduling() -> bool:
    """要求5: 高权重流优先出现在发送帧序列里"""
    print("\n" + "=" * 60)
    print("TEST 5: 优先级调度 (高权重流优先发送)")
    print("=" * 60)

    try:
        from streams import StreamManager
        from frames import DataFrame

        sm = StreamManager(is_client=True)

        s1 = sm.create_stream()
        s2 = sm.create_stream()
        s3 = sm.create_stream()

        sm.update_priority(s1.stream_id, False, 0, 16)
        sm.update_priority(s2.stream_id, False, 0, 64)
        sm.update_priority(s3.stream_id, False, 0, 200)

        s1.queue_send_frame(DataFrame.create(b"data1", stream_id=s1.stream_id))
        s2.queue_send_frame(DataFrame.create(b"data2", stream_id=s2.stream_id))
        s3.queue_send_frame(DataFrame.create(b"data3", stream_id=s3.stream_id))

        order = sm.priority_tree.get_send_order({
            s1.stream_id, s2.stream_id, s3.stream_id
        })

        print(f"Stream weights: s1={s1.stream_id}=16, s2={s2.stream_id}=64, s3={s3.stream_id}=200")
        print(f"Expected order: s3 (200), s2 (64), s1 (16)")
        print(f"Actual order:   {order}")

        expected = [s3.stream_id, s2.stream_id, s1.stream_id]
        if list(order) == list(expected):
            print("\n✅ TEST 5 PASSED: 高权重流优先发送")
            return True
        else:
            print(f"\n❌ TEST 5 FAILED: Expected {expected}, got {order}")
            return False

    except Exception as e:
        print(f"\n❌ TEST 5 FAILED: {e}")
        import traceback
        traceback.print_exc()
        return False


if __name__ == '__main__':
    print("=" * 60)
    print("HTTP/2 协议栈验收测试")
    print("=" * 60)

    results = []
    results.append(("TEST 1: 奇数流请求", test_1_odd_stream_request()))
    results.append(("TEST 2: GET/POST响应", test_2_get_post_response()))
    results.append(("TEST 3: 错误处理", test_3_error_handling()))
    results.append(("TEST 4: HPACK稳定性", test_4_hpack_stability()))
    results.append(("TEST 5: 优先级调度", test_5_priority_scheduling()))

    print("\n" + "=" * 60)
    print("测试结果汇总")
    print("=" * 60)

    passed = 0
    failed = 0
    for name, result in results:
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"{status} {name}")
        if result:
            passed += 1
        else:
            failed += 1

    print(f"\n总计: {passed} 通过, {failed} 失败")
    print("=" * 60)

    sys.exit(0 if failed == 0 else 1)
