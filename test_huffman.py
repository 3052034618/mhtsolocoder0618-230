from hpack import HuffmanCodec

# 测试 'GET' (3个字符，应该没有歧义)
original = b"GET"
encoded = HuffmanCodec.encode(original)
decoded = HuffmanCodec.decode(encoded)
print(f"Original: {original}")
print(f"Encoded: {encoded.hex()} (len={len(encoded)})")
print(f"Decoded: {decoded}")
print(f"Match: {decoded == original}")
print()

# 测试 'POST'
original = b"POST"
encoded = HuffmanCodec.encode(original)
decoded = HuffmanCodec.decode(encoded)
print(f"Original: {original}")
print(f"Encoded: {encoded.hex()} (len={len(encoded)})")
print(f"Decoded: {decoded}")
print(f"Match: {decoded == original}")
print()

# 测试 'text/html' (9个字符)
original = b"text/html"
encoded = HuffmanCodec.encode(original)
decoded = HuffmanCodec.decode(encoded)
print(f"Original: {original}")
print(f"Encoded: {encoded.hex()} (len={len(encoded)})")
print(f"Decoded: {decoded}")
print(f"Match: {decoded == original}")
print()

# 测试更长的字符串
original = b"http://example.com"
encoded = HuffmanCodec.encode(original)
decoded = HuffmanCodec.decode(encoded)
print(f"Original: {original}")
print(f"Encoded: {encoded.hex()} (len={len(encoded)})")
print(f"Decoded: {decoded}")
print(f"Match: {decoded == original}")
print()

# 测试典型的HTTP请求行
original = b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n"
encoded = HuffmanCodec.encode(original)
decoded = HuffmanCodec.decode(encoded)
print(f"Original len: {len(original)}, Encoded len: {len(encoded)}")
print(f"Compression ratio: {len(encoded)/len(original):.2f}x")
print(f"Match: {decoded == original}")
