print("=== Test Priority Scheduling ===")

from constants import FrameType
from streams import StreamManager
from frames import DataFrame

# Create stream manager
sm = StreamManager(is_client=True)

# Create 3 streams
print("\n--- Creating streams ---")
s1 = sm.create_stream()  # stream 1
s2 = sm.create_stream()  # stream 3
s3 = sm.create_stream()  # stream 5

print(f"Streams: {s1.stream_id}, {s2.stream_id}, {s3.stream_id}")

# Set different priorities
print("\n--- Setting priorities ---")
sm.update_priority(s1.stream_id, False, 0, 16)   # weight 16
sm.update_priority(s2.stream_id, False, 0, 64)   # weight 64
sm.update_priority(s3.stream_id, False, 0, 200)  # weight 200 (highest)

print(f"Stream {s1.stream_id}: weight=16 (lowest)")
print(f"Stream {s2.stream_id}: weight=64 (medium)")
print(f"Stream {s3.stream_id}: weight=200 (highest)")

# Add data to send
print("\n--- Adding data to send ---")
s1.queue_send_frame(DataFrame.create(b"data1", stream_id=s1.stream_id))
s2.queue_send_frame(DataFrame.create(b"data2", stream_id=s2.stream_id))
s3.queue_send_frame(DataFrame.create(b"data3", stream_id=s3.stream_id))

print(f"Stream {s1.stream_id} has {len(s1.send_buffer)} frames")
print(f"Stream {s2.stream_id} has {len(s2.send_buffer)} frames")
print(f"Stream {s3.stream_id} has {len(s3.send_buffer)} frames")

# Get send order
print("\n--- Getting send order ---")
active_streams = {s1.stream_id, s2.stream_id, s3.stream_id}
order = sm.priority_tree.get_send_order(active_streams)
print(f"Expected order: {s3.stream_id} (200), {s2.stream_id} (64), {s1.stream_id} (16)")
print(f"Actual order:   {order}")

expected = [s3.stream_id, s2.stream_id, s1.stream_id]
if list(order) == list(expected):
    print(f"\n✅ Priority scheduling works correctly!")
else:
    print(f"\n❌ Priority scheduling failed!")
    print(f"   Expected: {list(expected)}")
    print(f"   Got:      {list(order)}")

# Now let's test with connection-level scheduling
print("\n" + "=" * 60)
print("Test 2: Connection-level priority scheduling")
print("=" * 60)

from connection import HTTP2Connection
from frames import FrameCodec

client = HTTP2Connection(is_client=True)

# Handshake
client_data = client.connect()
print(f"Client connected")

# Create streams with different priorities
print("\n--- Creating streams with priorities ---")

# High priority stream (weight 200)
high_stream_id = client.send_headers(
    [(':method', 'GET'), (':path', '/high'),
     (':authority', 'example.com'), (':scheme', 'http')],
    stream_id=1, end_stream=True,
    weight=200
)
print(f"High priority stream: {high_stream_id}, weight=200")

# Low priority stream (weight 16)
low_stream_id = client.send_headers(
    [(':method', 'GET'), (':path', '/low'),
     (':authority', 'example.com'), (':scheme', 'http')],
    stream_id=3, end_stream=True,
    weight=16
)
print(f"Low priority stream: {low_stream_id}, weight=16")

# Now add DATA frames to both streams at the same time
print("\n--- Adding DATA frames to both streams ---")

# Add multiple data to low priority first, then high priority
# But high priority should be sent first

# First, let's check the send queue
print("\n--- Current send queue ---")
frames = []
while client._send_queue:
    frame = client._send_queue.popleft()
    frames.append(frame)
    print(f"  {frame.type.name} stream={frame.stream_id} weight=?")

# Now let's queue some DATA frames
print("\n--- Queueing DATA frames (low first, then high) ---")

# Queue low priority data first
low_stream = client.stream_manager.get_stream(low_stream_id)
high_stream = client.stream_manager.get_stream(high_stream_id)

for i in range(3):
    low_stream.queue_send_frame(
        DataFrame.create(f"low{i}".encode(), stream_id=low_stream_id)
    )

for i in range(3):
    high_stream.queue_send_frame(
        DataFrame.create(f"high{i}".encode(), stream_id=high_stream_id)
    )

# Now get the send order from priority tree
print("\n--- Priority send order ---")
active = {low_stream_id, high_stream_id}
order = client.stream_manager.priority_tree.get_send_order(active)
print(f"Streams with data: {active}")
print(f"Send order: {order}")

expected = [high_stream_id, low_stream_id]
if list(order) == list(expected):
    print(f"\n✅ Connection-level priority works!")
else:
    print(f"\n❌ Connection-level priority failed!")
    print(f"   Expected: {list(expected)}")
    print(f"   Got:      {list(order)}")

# Let's also verify by actually sending frames
print("\n--- Simulating actual frame sending ---")

# Get all frames from both streams
all_frames = []
for stream_id in order:
    stream = client.stream_manager.get_stream(stream_id)
    while stream.has_data_to_send():
        frame = stream.dequeue_send_frame(1024)  # max_size=1024
        if frame:
            all_frames.append(frame)

print(f"Frame order:")
for i, frame in enumerate(all_frames):
    print(f"  {i}: {frame.type.name} stream={frame.stream_id} data={frame.payload}")

# Check if all high priority frames come before low priority frames
high_count = 0
low_count = 0
high_first = True
for frame in all_frames:
    if frame.stream_id == high_stream_id:
        high_count += 1
        if low_count > 0:
            high_first = False
    elif frame.stream_id == low_stream_id:
        low_count += 1

print(f"\nHigh priority frames: {high_count}")
print(f"Low priority frames: {low_count}")

if high_first and high_count > 0 and low_count > 0:
    print(f"\n✅ High priority frames are sent before low priority frames!")
else:
    print(f"\n❌ Frame ordering issue")

print("\n" + "=" * 60)
print("All priority tests completed!")
print("=" * 60)
