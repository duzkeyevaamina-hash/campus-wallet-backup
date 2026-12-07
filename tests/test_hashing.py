from app.hashing import sha256_bytes, sha256_chunks, sha256_file


def test_known_vector():
    # SHA-256("abc") from the FIPS 180-2 standard
    assert sha256_bytes(b"abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"


def test_chunked_equals_whole(tmp_path):
    data = bytes(range(256)) * 5000
    path = tmp_path / "f.bin"
    path.write_bytes(data)
    assert sha256_chunks([data[:1000], data[1000:]]) == sha256_bytes(data) == sha256_file(str(path))


def test_one_bit_changes_hash():
    assert sha256_bytes(b"receipt 1000 KZT") != sha256_bytes(b"receipt 1001 KZT")
