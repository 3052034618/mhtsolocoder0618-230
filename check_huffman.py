from hpack import HUFFMAN_CODES, HUFFMAN_CODE_LENGTHS

codes = []
for byte in range(256):
    code = HUFFMAN_CODES[byte]
    length = HUFFMAN_CODE_LENGTHS[byte]
    codes.append((code, length, byte))

# 检查前缀冲突
has_conflict = False
for i, (code1, len1, byte1) in enumerate(codes):
    for j, (code2, len2, byte2) in enumerate(codes):
        if i == j:
            continue
        if len1 < len2:
            # 检查 code1 是否是 code2 的前缀
            shift = len2 - len1
            prefix = code2 >> shift
            if prefix == code1:
                print(f"Conflict: {chr(byte1) if 32 <= byte1 < 127 else hex(byte1)} ({hex(byte1)}) code={code1:0{len1}b} len={len1} is prefix of {chr(byte2) if 32 <= byte2 < 127 else hex(byte2)} ({hex(byte2)}) code={code2:0{len2}b} len={len2}")
                has_conflict = True

if not has_conflict:
    print("No prefix conflicts found!")
else:
    print(f"\nFound conflicts!")

# 检查 't' 和 'R'
print(f"\nt (0x74): code={HUFFMAN_CODES[0x74]:0{HUFFMAN_CODE_LENGTHS[0x74]}b} len={HUFFMAN_CODE_LENGTHS[0x74]}")
print(f"R (0x52): code={HUFFMAN_CODES[0x52]:0{HUFFMAN_CODE_LENGTHS[0x52]}b} len={HUFFMAN_CODE_LENGTHS[0x52]}")
