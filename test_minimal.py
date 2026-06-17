print("Hello World")

from constants import FrameType
print("FrameType.DATA:", FrameType.DATA)

from hpack import HPACKEncoder, HPACKDecoder
print("HPACK imported successfully")

encoder = HPACKEncoder(use_huffman=False)
decoder = HPACKDecoder()

headers = [(':method', 'GET'), (':path', '/')]
encoded = encoder.encode(headers)
print(f"Encoded: {encoded.hex()}")

decoded = decoder.decode(encoded)
print(f"Decoded: {decoded}")
print(f"Match: {decoded == headers}")

print("Done!")
