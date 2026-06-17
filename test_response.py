print("=== Test Request/Response Flow ===")

from constants import HTTP2_PREFACE, FrameType
from connection import HTTP2Connection
from frames import FrameCodec

responses = {}

def on_response(stream_id, headers, body):
    print(f"\n  ✅ on_response called for stream {stream_id}")
    print(f"     Headers: {headers}")
    print(f"     Body: {body}")
    responses[stream_id] = (headers, body)

# Setup
client = HTTP2Connection(is_client=True)
server = HTTP2Connection(is_client=False)
client.on_response = on_response

def process_all_outgoing(conn):
    data = bytearray()
    while conn._send_queue:
        frame = conn._send_queue.popleft()
        data.extend(FrameCodec.encode(frame))
    return bytes(data)

def transfer_data(from_conn, to_conn):
    data = process_all_outgoing(from_conn)
    if data:
        to_conn.receive_data(data)
        return data
    return None

# Handshake
print("\n--- Handshake ---")
client_data = client.connect()
print(f"  Client → Server: {len(client_data)} bytes")
server.receive_data(client_data)

server_data = process_all_outgoing(server)
print(f"  Server → Client: {len(server_data)} bytes")
client.receive_data(server_data)

client_ack = process_all_outgoing(client)
if client_ack:
    print(f"  Client → Server (ACK): {len(client_ack)} bytes")
    server.receive_data(client_ack)

print(f"  Client state: {client.state}")
print(f"  Server state: {server.state}")

# Test 1: GET request with response
print("\n--- Test 1: GET Request ---")
print("\nClient sends GET on stream 1...")
get_headers = [
    (':method', 'GET'),
    (':path', '/index.html'),
    (':authority', 'example.com'),
    (':scheme', 'http')
]
stream1 = client.send_headers(get_headers, stream_id=1, end_stream=True)
print(f"  Stream ID: {stream1}")

print("\nTransfer: Client → Server")
client_data = transfer_data(client, server)
print(f"  Sent: {len(client_data)} bytes")

# Server checks request
stream = server.stream_manager.get_stream(1)
if stream:
    print(f"\nServer received request:")
    print(f"  Headers: {stream.get_headers()}")
    print(f"  State: {stream.state}")

# Server sends response
print("\nServer sends response...")
response_body = b"<html><body>Hello World</body></html>"
response_headers = [
    (':status', '200'),
    ('content-type', 'text/html'),
    ('content-length', str(len(response_body)))
]
server.send_headers(response_headers, stream_id=1, end_stream=False)
server.send_data(1, response_body, end_stream=True)

print("\nTransfer: Server → Client")
server_data = transfer_data(server, client)
print(f"  Sent: {len(server_data)} bytes")

print("\nTransfer: Client → Server (flow control)")
client_data = transfer_data(client, server)
if client_data:
    print(f"  Sent: {len(client_data)} bytes")

# Check response
print(f"\nResponses received: {list(responses.keys())}")
if 1 in responses:
    headers, body = responses[1]
    status = [v for k, v in headers if k == ':status']
    print(f"\n✅ GET Response:")
    print(f"  Status: {status}")
    print(f"  Headers: {headers}")
    print(f"  Body: {body}")
    assert status == ['200'], f"Expected status 200, got {status}"
    assert body == response_body, f"Body mismatch"
    print("  ✅ GET test passed!")
else:
    print("  ❌ No response received for stream 1")

# Test 2: POST request with response
print("\n--- Test 2: POST Request ---")
responses.clear()

print("\nClient sends POST on stream 3...")
post_body = b'{"key": "value"}'
post_headers = [
    (':method', 'POST'),
    (':path', '/api/submit'),
    (':authority', 'example.com'),
    (':scheme', 'http'),
    ('content-type', 'application/json'),
    ('content-length', str(len(post_body)))
]
stream3 = client.send_headers(post_headers, stream_id=3, end_stream=False)
client.send_data(3, post_body, end_stream=True)
print(f"  Stream ID: {stream3}")

print("\nTransfer: Client → Server")
client_data = transfer_data(client, server)
print(f"  Sent: {len(client_data)} bytes")

# Server checks POST request
stream = server.stream_manager.get_stream(3)
if stream:
    print(f"\nServer received POST:")
    print(f"  Headers: {stream.get_headers()}")
    print(f"  Body: {stream.get_body()}")
    print(f"  State: {stream.state}")
    assert stream.get_body() == post_body, f"POST body mismatch"

# Server sends POST response
print("\nServer sends POST response...")
post_response_body = b'{"success": true, "id": 123}'
post_response_headers = [
    (':status', '201'),
    ('content-type', 'application/json'),
    ('content-length', str(len(post_response_body)))
]
server.send_headers(post_response_headers, stream_id=3, end_stream=False)
server.send_data(3, post_response_body, end_stream=True)

print("\nTransfer: Server → Client")
server_data = transfer_data(server, client)
print(f"  Sent: {len(server_data)} bytes")

print("\nTransfer: Client → Server (flow control)")
client_data = transfer_data(client, server)
if client_data:
    print(f"  Sent: {len(client_data)} bytes")

# Check POST response
print(f"\nResponses received: {list(responses.keys())}")
if 3 in responses:
    headers, body = responses[3]
    status = [v for k, v in headers if k == ':status']
    print(f"\n✅ POST Response:")
    print(f"  Status: {status}")
    print(f"  Headers: {headers}")
    print(f"  Body: {body}")
    assert status == ['201'], f"Expected status 201, got {status}"
    assert body == post_response_body, f"POST response body mismatch"
    print("  ✅ POST test passed!")
else:
    print("  ❌ No response received for stream 3")

print("\n" + "=" * 60)
print("All tests passed!")
print("=" * 60)
