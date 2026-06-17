print("=== Test Error Handling ===")

import struct
from constants import HTTP2_PREFACE, FrameType, FrameFlag, ErrorCode
from connection import HTTP2Connection
from frames import FrameCodec, DataFrame, Frame, SettingsFrame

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

def setup_connection():
    client = HTTP2Connection(is_client=True)
    server = HTTP2Connection(is_client=False)
    server.on_connection_error = on_connection_error
    errors.clear()
    
    # Handshake
    client_data = client.connect()
    server.receive_data(client_data)
    
    server_out = process_all_outgoing(server)
    client.receive_data(server_out)
    
    client_ack = process_all_outgoing(client)
    if client_ack:
        server.receive_data(client_ack)
    
    return client, server

# Test 1: Invalid stream ID (even stream for client)
print("\n--- Test 1: Invalid stream ID (even stream for client) ---")
client, server = setup_connection()

try:
    client.send_headers([
        (':method', 'GET'),
        (':path', '/'),
    ], stream_id=2, end_stream=True)
    print("  ❌ Should have raised ValueError")
except ValueError as e:
    print(f"  ✅ Correctly rejected even stream ID: {e}")

# Test 2: Invalid frame type
print("\n--- Test 2: Invalid frame type ---")
client, server = setup_connection()
errors.clear()

# Construct a frame with invalid type (0xFF) directly using bytes
# Frame header format: >HBBBI (length_hi, length_lo, type, flags, stream_id)
# = 2 + 1 + 1 + 1 + 4 = 9 bytes
bad_frame_bytes = struct.pack(">HBBBI", 0, 0, 0xFF, 0, 0)
print(f"  Sending bad frame type: {bad_frame_bytes.hex()}")

server.receive_data(bad_frame_bytes)

server_out = process_all_outgoing(server)
print(f"  Server response: {server_out.hex()}")

has_goaway = b'\x00\x00\x08\x07' in server_out  # GOAWAY frame header

if has_goaway or errors:
    print(f"  ✅ Server sent GOAWAY or reported error")
    if errors:
        print(f"     Errors: {errors}")
else:
    print("  ⚠️  Server did not send GOAWAY")

# Test 3: DATA frame on stream 0
print("\n--- Test 3: DATA frame on stream 0 ---")
client, server = setup_connection()
errors.clear()

bad_data_frame = DataFrame.create(b'bad data', stream_id=0)
encoded_bad_data = FrameCodec.encode(bad_data_frame)
print(f"  Sending DATA frame on stream 0: {encoded_bad_data.hex()}")

server.receive_data(encoded_bad_data)

server_out = process_all_outgoing(server)
print(f"  Server response: {server_out.hex()}")

has_goaway_or_rst = b'\x00\x00\x08\x07' in server_out or b'\x00\x00\x04\x03' in server_out

if has_goaway_or_rst or errors:
    print(f"  ✅ Server sent GOAWAY/RST_STREAM or reported error")
    if errors:
        print(f"     Errors: {errors}")
else:
    print("  ⚠️  Server did not send GOAWAY/RST_STREAM")

# Test 4: SETTINGS frame on non-zero stream
print("\n--- Test 4: SETTINGS frame on non-zero stream ---")
client, server = setup_connection()
errors.clear()

# Create a SETTINGS frame on stream 1 (invalid)
# Each setting is 6 bytes: 2 bytes identifier + 4 bytes value
settings_data = struct.pack('>HI', 1, 65535)  # HEADER_TABLE_SIZE = 65535
# Frame header format: >HBBBI (length_hi, length_lo, type, flags, stream_id)
# length=6, so length_hi=0, length_lo=6
bad_settings_bytes = struct.pack(">HBBBI", 0, 6, 4, 0, 1) + settings_data
print(f"  Sending SETTINGS frame on stream 1: {bad_settings_bytes.hex()}")

server.receive_data(bad_settings_bytes)

server_out = process_all_outgoing(server)
print(f"  Server response: {server_out.hex()}")

if errors or b'\x00\x00\x08\x07' in server_out:
    print(f"  ✅ Server correctly handled invalid SETTINGS stream")
    if errors:
        print(f"     Errors: {errors}")
else:
    print("  ⚠️  Server did not report error")

# Test 5: Make sure process doesn't hang
print("\n--- Test 5: Process does not hang ---")
print("  (Running all error tests again with timeout check)")

import time
start_time = time.time()

client, server = setup_connection()
errors.clear()

# Send multiple bad frames
for i in range(5):
    bad_frame_bytes = struct.pack(">HBBBI", 0, 0, 0xFF, 0, 0)
    server.receive_data(bad_frame_bytes)
    process_all_outgoing(server)

elapsed = time.time() - start_time
print(f"  ✅ Completed in {elapsed:.2f} seconds (no hang)")
assert elapsed < 5.0, "Process hung!"

# Test 6: RST_STREAM for non-existent stream
print("\n--- Test 6: RST_STREAM for non-existent stream ---")
client, server = setup_connection()
errors.clear()

# Send HEADERS to a closed/non-existent stream
headers = [(':method', 'GET'), (':path', '/')]
from hpack import HPACKEncoder
encoder = HPACKEncoder(use_huffman=False)
encoded_headers = encoder.encode(headers)

# But first RST the stream
from frames import RstStreamFrame
rst_frame = RstStreamFrame.create(99, ErrorCode.STREAM_CLOSED)
encoded_rst = FrameCodec.encode(rst_frame)
print(f"  Sending RST_STREAM for non-existent stream 99")
server.receive_data(encoded_rst)
server_out = process_all_outgoing(server)
print(f"  Server response: {server_out.hex()}")

# Now send headers to that stream
from frames import HeadersFrame
headers_frame = HeadersFrame.create(encoded_headers, stream_id=99, end_stream=True, end_headers=True)
encoded_headers_frame = FrameCodec.encode(headers_frame)
print(f"  Sending HEADERS to stream 99")
server.receive_data(encoded_headers_frame)
server_out = process_all_outgoing(server)
print(f"  Server response: {server_out.hex()}")

has_rst = b'\x00\x00\x04\x03' in server_out  # RST_STREAM frame header
if has_rst or errors:
    print(f"  ✅ Server correctly handled non-existent stream")
else:
    print("  ⚠️  Server did not send RST_STREAM")

print("\n" + "=" * 60)
print("All error handling tests completed!")
print("=" * 60)
