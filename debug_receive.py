print("=== Debug receive_data ===")

from constants import HTTP2_PREFACE, FrameType, FRAME_HEADER_LEN
from connection import HTTP2Connection
from frames import FrameCodec

# Setup
client = HTTP2Connection(is_client=True)
server = HTTP2Connection(is_client=False)

# Handshake
print("\n--- Handshake ---")
client_data = client.connect()
frames = server.receive_data(client_data)

server_out = bytearray()
while server._send_queue:
    frame = server._send_queue.popleft()
    server_out.extend(FrameCodec.encode(frame))

frames = client.receive_data(bytes(server_out))

client_ack = bytearray()
while client._send_queue:
    frame = client._send_queue.popleft()
    client_ack.extend(FrameCodec.encode(frame))

if client_ack:
    frames = server.receive_data(bytes(client_ack))

print(f"Client state: {client.state}")
print(f"Server state: {server.state}")

# Test send_headers
print("\n--- Sending GET on stream 1 ---")
headers = [
    (':method', 'GET'),
    (':path', '/'),
    (':authority', 'example.com'),
    (':scheme', 'http')
]

stream_id = client.send_headers(headers, stream_id=1, end_stream=True)
print(f"Stream ID: {stream_id}")

# Get the frame
client_data = bytearray()
while client._send_queue:
    frame = client._send_queue.popleft()
    client_data.extend(FrameCodec.encode(frame))
    print(f"  Frame: {frame.type.name} stream={frame.stream_id} flags={frame.flags} length={frame.length}")

print(f"Client data: {bytes(client_data).hex()}")
print(f"Client data length: {len(client_data)}")

# Try to decode manually
print("\n--- Manual decode ---")
if len(client_data) >= FRAME_HEADER_LEN:
    length, frame_type, flags, stream_id = FrameCodec.decode_header(bytes(client_data))
    print(f"  Decoded header: length={length}, type={frame_type}, flags={flags}, stream={stream_id}")
    print(f"  Total needed: {FRAME_HEADER_LEN + length}")
    print(f"  Actual available: {len(client_data)}")

# Server receives - let's trace through
print("\n--- Server receive trace ---")
print(f"Server state before: {server.state}")
print(f"Server read buffer before: {bytes(server._read_buffer).hex()}")

try:
    with server._lock:
        server._read_buffer.extend(bytes(client_data))
        print(f"Server read buffer after extend: {bytes(server._read_buffer).hex()}")
        print(f"Read buffer length: {len(server._read_buffer)}")
        
        processed = 0
        while True:
            if len(server._read_buffer) < FRAME_HEADER_LEN:
                print(f"  Not enough data for header: {len(server._read_buffer)} < {FRAME_HEADER_LEN}")
                break
            
            length, frame_type, flags, stream_id = FrameCodec.decode_header(bytes(server._read_buffer))
            print(f"  Decoded: length={length}, type={frame_type}, flags={flags}, stream={stream_id}")
            
            total_length = FRAME_HEADER_LEN + length
            print(f"  Total needed: {total_length}, available: {len(server._read_buffer)}")
            
            if len(server._read_buffer) < total_length:
                print(f"  Not enough data for full frame")
                break
            
            frame_data = bytes(server._read_buffer[:total_length])
            frame, _ = FrameCodec.decode(frame_data)
            server._read_buffer = server._read_buffer[total_length:]
            print(f"  Decoded frame: {frame.type.name} stream={frame.stream_id}")
            
            print(f"  Calling _handle_frame...")
            server._handle_frame(frame)
            print(f"  _handle_frame completed")
            
            processed += 1
            
        print(f"Processed {processed} frames")
except Exception as e:
    print(f"Error: {e}")
    import traceback
    traceback.print_exc()

print("\n--- Server streams after ---")
print(f"Streams: {list(server.stream_manager.streams.keys())}")
