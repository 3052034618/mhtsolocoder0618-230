print("=== Step 3: Test send_headers ===")

from constants import HTTP2_PREFACE, FrameType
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

try:
    stream_id = client.send_headers(headers, stream_id=1, end_stream=True)
    print(f"Stream ID: {stream_id}")
except Exception as e:
    print(f"Error sending headers: {e}")
    import traceback
    traceback.print_exc()
    exit(1)

# Get the frame
print("\n--- Client send queue ---")
client_data = bytearray()
while client._send_queue:
    frame = client._send_queue.popleft()
    client_data.extend(FrameCodec.encode(frame))
    print(f"  Frame: {frame.type.name} stream={frame.stream_id} flags={frame.flags} length={frame.length}")

print(f"Client data: {bytes(client_data).hex()}")

# Server receives
print("\n--- Server receiving ---")
try:
    frames = server.receive_data(bytes(client_data))
    print(f"Frames processed: {len(frames)}")
    for f in frames:
        print(f"  - {f.type.name} stream={f.stream_id} flags={f.flags}")
except Exception as e:
    print(f"Error receiving: {e}")
    import traceback
    traceback.print_exc()
    exit(1)

# Check server streams
print("\n--- Server streams ---")
print(f"Streams: {list(server.stream_manager.streams.keys())}")
stream = server.stream_manager.get_stream(1)
if stream:
    print(f"Stream 1 headers: {stream.get_headers()}")
    print(f"Stream 1 state: {stream.state}")
    print(f"Headers complete: {stream.headers_complete}")

print("\n✅ Step 3 passed!")
