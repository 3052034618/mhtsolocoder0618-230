print("=== Debug SETTINGS decode ===")

import struct
from constants import FrameType, FRAME_HEADER_LEN
from frames import FrameCodec

# Create SETTINGS frame on stream 1
settings_data = struct.pack('>HH', 1, 65535)
bad_settings_bytes = struct.pack(">HBBBI", 0, 6, 4, 0, 1) + settings_data
print(f"Data: {bad_settings_bytes.hex()}")
print(f"Length: {len(bad_settings_bytes)}")

# Decode header
print("\n--- Decode header ---")
length, frame_type, flags, stream_id = FrameCodec.decode_header(bad_settings_bytes)
print(f"length={length}, type={frame_type}, flags={flags}, stream={stream_id}")

# Try to decode full frame
print("\n--- Decode full frame ---")
try:
    frame, consumed = FrameCodec.decode(bad_settings_bytes)
    print(f"Success! frame={frame.type.name}, stream={frame.stream_id}, consumed={consumed}")
except Exception as e:
    print(f"Error: {e}")
    import traceback
    traceback.print_exc()

# Now try with stream_id=0
print("\n--- Try with stream_id=0 ---")
good_settings_bytes = struct.pack(">HBBBI", 0, 6, 4, 0, 0) + settings_data
try:
    frame, consumed = FrameCodec.decode(good_settings_bytes)
    print(f"Success! frame={frame.type.name}, stream={frame.stream_id}, consumed={consumed}")
except Exception as e:
    print(f"Error: {e}")
    import traceback
    traceback.print_exc()
