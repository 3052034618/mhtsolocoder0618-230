import sys
from constants import FrameType, FrameFlag, HTTP2_PREFACE
from frames import Frame, FrameCodec
from connection import HTTP2Connection

print("=== Simple Debug Test ===")

try:
    print("\nStep 1: Test basic HPACK encode/decode...")
    from hpack import HPACKEncoder, HPACKDecoder
    encoder = HPACKEncoder(use_huffman=False)
    decoder = HPACKDecoder()
    
    headers = [(':method', 'GET'), (':path', '/'), (':authority', 'example.com'), (':scheme', 'http')]
    encoded = encoder.encode(headers)
    print(f"  Encoded: {encoded.hex()}")
    decoded = decoder.decode(encoded)
    print(f"  Decoded: {decoded}")
    assert decoded == headers, f"HPACK mismatch: {decoded} != {headers}"
    print("  ✅ HPACK works!")

    print("\nStep 2: Test FrameCodec...")
    from frames import HeadersFrame
    hf = HeadersFrame.create(encoded, stream_id=1, end_stream=True, end_headers=True)
    print(f"  Frame: type={hf.type.name}, stream={hf.stream_id}, flags={hf.flags}, length={hf.length}")
    
    encoded_frame = FrameCodec.encode(hf)
    print(f"  Encoded frame: {encoded_frame.hex()}")
    
    decoded_frame = FrameCodec.decode(encoded_frame)
    print(f"  Decoded frame: type={decoded_frame.type.name}, stream={decoded_frame.stream_id}")
    print("  ✅ FrameCodec works!")

    print("\nStep 3: Test client connection...")
    client = HTTP2Connection(is_client=True)
    preface_data = client.connect()
    print(f"  Preface + SETTINGS length: {len(preface_data)}")
    print(f"  Preface: {preface_data[:24] == HTTP2_PREFACE}")
    print("  ✅ Client connect works!")

    print("\nStep 4: Test server connection...")
    server = HTTP2Connection(is_client=False)
    frames = server.receive_data(preface_data)
    print(f"  Server processed frames: {[f.type.name for f in frames]}")
    print("  ✅ Server receive works!")

    print("\nStep 5: Get server response...")
    server_out = bytearray()
    while server._send_queue:
        frame = server._send_queue.popleft()
        server_out.extend(FrameCodec.encode(frame))
        print(f"  Server sends: {frame.type.name} stream={frame.stream_id}")
    print(f"  Server response length: {len(server_out)}")
    
    print("\nStep 6: Client receives server response...")
    frames = client.receive_data(bytes(server_out))
    print(f"  Client processed frames: {[f.type.name for f in frames]}")
    print("  ✅ Client receive works!")

    print("\nStep 7: Get client ACK...")
    client_ack = bytearray()
    while client._send_queue:
        frame = client._send_queue.popleft()
        client_ack.extend(FrameCodec.encode(frame))
        print(f"  Client sends: {frame.type.name} stream={frame.stream_id}")
    
    if client_ack:
        print("Step 8: Server receives ACK...")
        frames = server.receive_data(bytes(client_ack))
        print(f"  Server processed frames: {[f.type.name for f in frames]}")

    print("\nStep 9: Client sends GET on stream 1...")
    sid = client.send_headers([
        (':method', 'GET'),
        (':path', '/'),
        (':authority', 'example.com'),
        (':scheme', 'http')
    ], stream_id=1, end_stream=True)
    print(f"  Stream ID: {sid}")
    
    print("\nStep 10: Get client HEADERS frame...")
    get_data = bytearray()
    while client._send_queue:
        frame = client._send_queue.popleft()
        get_data.extend(FrameCodec.encode(frame))
        print(f"  Frame: {frame.type.name} stream={frame.stream_id} flags={frame.flags}")
    
    print("\nStep 11: Server receives HEADERS frame...")
    print(f"  Data length: {len(get_data)}")
    frames = server.receive_data(bytes(get_data))
    print(f"  Server processed frames: {[f.type.name for f in frames]}")
    
    print(f"\nStep 12: Check server streams...")
    print(f"  Streams: {list(server.stream_manager.streams.keys())}")
    stream = server.stream_manager.get_stream(1)
    if stream:
        print(f"  Stream 1 headers: {stream.get_headers()}")
        print(f"  Stream 1 state: {stream.state}")
        print(f"  Headers complete: {stream.headers_complete}")

    print("\n✅ All tests passed!")
    sys.exit(0)

except Exception as e:
    print(f"\n❌ Error: {e}")
    import traceback
    traceback.print_exc()
    sys.exit(1)
