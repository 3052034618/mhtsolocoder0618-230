print("=== Debug Priority Scheduling ===")

from constants import FrameType, StreamState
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

print(f"Stream {s1.stream_id}: state={s1.state}, can_send={s1.can_send}, has_data={s1.has_data_to_send()}")
print(f"Stream {s2.stream_id}: state={s2.state}, can_send={s2.can_send}, has_data={s2.has_data_to_send()}")
print(f"Stream {s3.stream_id}: state={s3.state}, can_send={s3.can_send}, has_data={s3.has_data_to_send()}")

# Add data to send
print("\n--- Adding data to send ---")
s1.queue_send_frame(DataFrame.create(b"data1", stream_id=s1.stream_id))
s2.queue_send_frame(DataFrame.create(b"data2", stream_id=s2.stream_id))
s3.queue_send_frame(DataFrame.create(b"data3", stream_id=s3.stream_id))

print(f"Stream {s1.stream_id}: state={s1.state}, can_send={s1.can_send}, has_data={s1.has_data_to_send()}")
print(f"Stream {s2.stream_id}: state={s2.state}, can_send={s2.can_send}, has_data={s2.has_data_to_send()}")
print(f"Stream {s3.stream_id}: state={s3.state}, can_send={s3.can_send}, has_data={s3.has_data_to_send()}")

# Let's manually change stream states to OPEN to simulate they are active
print("\n--- Changing stream states to OPEN ---")
s1.state = StreamState.OPEN
s2.state = StreamState.OPEN
s3.state = StreamState.OPEN

print(f"Stream {s1.stream_id}: state={s1.state}, can_send={s1.can_send}, has_data={s1.has_data_to_send()}")
print(f"Stream {s2.stream_id}: state={s2.state}, can_send={s2.can_send}, has_data={s2.has_data_to_send()}")
print(f"Stream {s3.stream_id}: state={s3.state}, can_send={s3.can_send}, has_data={s3.has_data_to_send()}")

# Get send order
print("\n--- Getting send order ---")
active_streams = {s1.stream_id, s2.stream_id, s3.stream_id}
order = sm.priority_tree.get_send_order(active_streams)
print(f"Expected order: {s3.stream_id} (200), {s2.stream_id} (64), {s1.stream_id} (16)")
print(f"Actual order:   {order}")

# Now let's look at the priority tree structure
print("\n--- Priority tree structure ---")
def print_tree(node, indent=0):
    prefix = "  " * indent
    if node.stream_id == 0:
        print(f"{prefix}Root (stream 0)")
    else:
        print(f"{prefix}Stream {node.stream_id} (weight={node.weight})")
    for child in sorted(node.children.values(), key=lambda n: n.weight, reverse=True):
        print_tree(child, indent + 1)

print_tree(sm.priority_tree.root)
