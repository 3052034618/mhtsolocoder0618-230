print("=== Debug SETTINGS on non-zero stream ===")

import struct
from constants import FrameType, ErrorCode
from connection import HTTP2Connection
from frames import FrameCodec

errors = []
def on_connection_error(error_code, message):
    print(f"  ⚠️  Connection error: {error_code.name}: {message}")
    errors.append(('connection', error_code, message))

def process_all_outgoing(conn):
    data = bytearray()
    while conn._send_queue:
        frame = conn._send_queue.popleft()
        data.extend(FrameCodec.encode(frame))
        print(f"    ← Sent: {frame.type.name} stream={frame.stream_id}")
    return bytes(data)

# Setup
client = HTTP2Connection(is_client=True)
server = HTTP2Connection(is_client=False)
server.on_connection_error = on_connection_error

# Handshake
print("\n--- Handshake ---")
client_data = client.connect()
server.receive_data(client_data)
server_out = process_all_outgoing(server)
client.receive_data(server_out)
client_ack = process_all_outgoing(client)
if client_ack:
    server.receive_data(client_ack)

print(f"Server state: {server.state}")
print(f"Errors before: {errors}")

# Create SETTINGS frame on stream 1
print("\n--- Sending SETTINGS on stream 1 ---")
settings_data = struct.pack('>HH', 1, 65535)
# Frame header: length_hi=0, length_lo=6, type=4 (SETTINGS), flags=0, stream_id=1
bad_settings_bytes = struct.pack(">HBBBI", 0, 6, 4, 0, 1) + settings_data
print(f"Data: {bad_settings_bytes.hex()}")
print(f"Length: {len(bad_settings_bytes)}")

# Let's decode the header manually
length, frame_type, flags, stream_id = FrameCodec.decode_header(bad_settings_bytes)
print(f"Decoded header: length={length}, type={frame_type}, flags={flags}, stream={stream_id}")

# Now receive it
print("\nReceiving...")
frames = server.receive_data(bad_settings_bytes)
print(f"Frames processed: {len(frames)}")

server_out = process_all_outgoing(server)
print(f"Server response: {server_out.hex()}")

print(f"Errors after: {errors}")
print(f"Server state: {server.state}")
