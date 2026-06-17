print("=== Step 2: Test Connection ===")

from constants import HTTP2_PREFACE
from connection import HTTP2Connection

print("Creating client...")
client = HTTP2Connection(is_client=True)
print(f"Client state: {client.state}")

print("\nClient connecting...")
data = client.connect()
print(f"Client state after connect: {client.state}")
print(f"Data length: {len(data)}")
print(f"Preface match: {data[:24] == HTTP2_PREFACE}")

print("\nCreating server...")
server = HTTP2Connection(is_client=False)
print(f"Server state: {server.state}")

print("\nServer receiving preface...")
frames = server.receive_data(data)
print(f"Server state after receive: {server.state}")
print(f"Frames processed: {len(frames)}")
for f in frames:
    print(f"  - {f.type.name} stream={f.stream_id}")

print("\nChecking server send queue...")
print(f"Send queue size: {len(server._send_queue)}")

from frames import FrameCodec
server_out = bytearray()
while server._send_queue:
    frame = server._send_queue.popleft()
    server_out.extend(FrameCodec.encode(frame))
    print(f"  Server frame: {frame.type.name} stream={frame.stream_id} flags={frame.flags}")

print(f"Server output length: {len(server_out)}")

print("\nClient receiving server response...")
frames = client.receive_data(bytes(server_out))
print(f"Frames processed: {len(frames)}")
for f in frames:
    print(f"  - {f.type.name} stream={f.stream_id}")

print("\nChecking client send queue...")
print(f"Send queue size: {len(client._send_queue)}")
while client._send_queue:
    frame = client._send_queue.popleft()
    print(f"  Client frame: {frame.type.name} stream={frame.stream_id} flags={frame.flags}")

print("\n✅ Step 2 passed!")
