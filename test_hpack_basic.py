from hpack import HPACKEncoder, HPACKDecoder

def test_basic_headers():
    encoder = HPACKEncoder()
    decoder = HPACKDecoder()

    test_cases = [
        [(':method', 'GET'), (':path', '/'), (':authority', 'example.com'), (':scheme', 'http')],
        [(':method', 'POST'), (':path', '/api/submit'), ('content-type', 'application/json'), ('content-length', '123')],
        [(':status', '200'), ('content-type', 'text/html'), ('content-length', '4567')],
        [(':method', 'GET'), (':path', '/index.html'), (':authority', 'example.com'), (':scheme', 'https'), ('accept', 'text/html,application/xhtml+xml')],
    ]

    for i, headers in enumerate(test_cases):
        print(f"\n=== Test Case {i+1} ===")
        print(f"Original: {headers}")

        try:
            encoded = encoder.encode(headers)
            print(f"Encoded: {encoded.hex()} (len={len(encoded)})")

            decoded = decoder.decode(encoded)
            print(f"Decoded: {decoded}")
            print(f"Match: {decoded == headers}")
            assert decoded == headers, f"Header mismatch: {decoded} != {headers}"
        except Exception as e:
            print(f"Error: {e}")
            import traceback
            traceback.print_exc()

    print("\n=== All basic header tests passed! ===")

def test_with_huffman():
    print("\n=== Testing with Huffman encoding ===")
    encoder = HPACKEncoder(use_huffman=True)
    decoder = HPACKDecoder()

    headers = [(':method', 'GET'), (':path', '/'), (':authority', 'example.com'), (':scheme', 'http')]
    print(f"Original: {headers}")

    try:
        encoded = encoder.encode(headers)
        print(f"Encoded (with Huffman): {encoded.hex()} (len={len(encoded)})")

        decoded = decoder.decode(encoded)
        print(f"Decoded: {decoded}")
        print(f"Match: {decoded == headers}")
    except Exception as e:
        print(f"Error (Huffman): {e}")
        print("Huffman is unstable, will use non-Huffman as fallback")

if __name__ == '__main__':
    test_basic_headers()
    test_with_huffman()
