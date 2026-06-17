import sys
import traceback
from constants import FrameType, FrameFlag, ErrorCode
from frames import Frame, FrameCodec
from connection import HTTP2Connection

print("=== Debug Test 1 ===")

client_conn = HTTP2Connection(is_client=True)
server_conn = HTTP2Connection(is_client=False)

try:
    print("\n1. Client connects...")
    client_data = client_conn.connect()
    print(f"   Client data: {client_data.hex()}")
    print(f"   Client preface: {client_data[:24]}")

    print("\n2. Server receives client preface + SETTINGS...")
    frames = server_conn.receive_data(client_data)
    print(f"   Server processed frames: {[f.type.name for f in frames]}")

    print("\n3. Get server outgoing data...")
    server_data = bytearray()
    while server_conn._send_queue:
        frame = server_conn._send_queue.popleft()
        encoded = FrameCodec.encode(frame)
        server_data.extend(encoded)
        print(f"   Server sending: {frame.type.name} stream={frame.stream_id} flags={frame.flags}")
    print(f"   Server data: {bytes(server_data).hex()}")

    print("\n4. Client receives server SETTINGS...")
    frames = client_conn.receive_data(bytes(server_data))
    print(f"   Client processed frames: {[f.type.name for f in frames]}")

    print("\n5. Get client ACK...")
    client_ack = bytearray()
    while client_conn._send_queue:
        frame = client_conn._send_queue.popleft()
        encoded = FrameCodec.encode(frame)
        client_ack.extend(encoded)
        print(f"   Client sending: {frame.type.name} stream={frame.stream_id} flags={frame.flags}")
    print(f"   Client ACK: {bytes(client_ack).hex()}")

    if client_ack:
        print("\n6. Server receives ACK...")
        frames = server_conn.receive_data(bytes(client_ack))
        print(f"   Server processed frames: {[f.type.name for f in frames]}")

    print("\n7. Client sends GET on stream 1...")
    stream_id = client_conn.send_headers([
        (':method', 'GET'),
        (':path', '/'),
        (':authority', 'example.com'),
        (':scheme', 'http')
    ], stream_id=1, end_stream=True)
    print(f"   Stream ID: {stream_id}")

    print("\n8. Get client HEADERS frame...")
    get_data = bytearray()
    while client_conn._send_queue:
        frame = client_conn._send_queue.popleft()
        encoded = FrameCodec.encode(frame)
        get_data.extend(encoded)
        print(f"   Client sending: {frame.type.name} stream={frame.stream_id} flags={frame.flags} length={frame.length}")
    print(f"   GET data: {bytes(get_data).hex()}")

    print("\n9. Server receives HEADERS frame...")
    frames = server_conn.receive_data(bytes(get_data))
    print(f"   Server processed frames: {[f.type.name for f in frames]}")

    print("\n10. Check server streams...")
    print(f"   Server streams: {list(server_conn.stream_manager.streams.keys())}")

    stream = server_conn.stream_manager.get_stream(1)
    if stream:
        print(f"   Stream 1 exists: True")
        print(f"   Stream 1 headers: {stream.get_headers()}")
        print(f"   Stream 1 headers complete: {stream.headers_complete}")
        print(f"   Stream 1 state: {stream.state}")
    else:
        print(f"   Stream 1 exists: False")

    print("\n✅ Debug Test 1 completed successfully!")

except Exception as e:
    print(f"\n❌ Error: {e}")
    traceback.print_exc()
    sys.exit(1)
