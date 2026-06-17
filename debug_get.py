from hpack import HuffmanCodec

# 检查 GET 的编码和解码
s = b'GET'
encoded = HuffmanCodec.encode(s)
print(f"Original: {s}")
print(f"Encoded: {encoded.hex()}")
print(f"Encoded bits: {''.join(f'{b:08b}' for b in encoded)}")

# 手动计算编码
from hpack import HUFFMAN_CODES
for c in s:
    code, length = HUFFMAN_CODES[c]
    print(f"  {chr(c)} (0x{c:02x}): code={bin(code)} length={length}")

# 计算总位数
total_bits = sum(HUFFMAN_CODES[c][1] for c in s)
print(f"Total bits: {total_bits}")
print(f"Padded to: {(total_bits + 7) // 8} bytes = {((total_bits + 7) // 8) * 8} bits")
print(f"Padding bits: {((total_bits + 7) // 8) * 8 - total_bits}")

# 尝试手动编码
bit_buffer = 0
bit_count = 0
for c in s:
    code, length = HUFFMAN_CODES[c]
    bit_buffer = (bit_buffer << length) | code
    bit_count += length

padding = (8 - (bit_count % 8)) % 8
if padding > 0:
    bit_buffer = (bit_buffer << padding) | ((1 << padding) - 1)
    bit_count += padding

manual_encoded = bytearray()
for i in range((bit_count + 7) // 8):
    shift = bit_count - (i + 1) * 8
    manual_encoded.append((bit_buffer >> shift) & 0xFF)

print(f"Manual encoded: {bytes(manual_encoded).hex()}")
print(f"Match: {bytes(manual_encoded) == encoded}")

# 尝试解码
decoded = HuffmanCodec.decode(encoded)
print(f"Decoded: {decoded}")
print(f"Match: {decoded == s}")

# 检查编码表中 'G', 'E', 'T' 的值
print("\nChecking Huffman codes:")
for c in [ord('G'), ord('E'), ord('T'), ord('u')]:
    code, length = HUFFMAN_CODES[c]
    print(f"  {chr(c)} (0x{c:02x}): code={code:0{length}b} (0x{code:x}) length={length}")
