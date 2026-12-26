"""AES-256-CTR, the cipher of files that Telegram serves from a CDN.

Telethon only offers a pure Python version, about 2 ms per KiB. OpenSSL comes
with Python itself; where it cannot be reached, the AES of cryptg is used.
"""
from __future__ import annotations

import ctypes
import hashlib  # noqa: F401 - makes Python load its own OpenSSL first.
import sys
from functools import lru_cache

import cryptg


@lru_cache(maxsize=1)
def _openssl():
    if sys.platform == "win32":
        names = ("libcrypto-3.dll", "libcrypto-3-x64.dll", "libcrypto-1_1.dll")
    elif sys.platform.startswith("linux"):
        names = ("libcrypto.so.3", "libcrypto.so.1.1")
    else:
        names = ()  # macOS aborts a process that loads the system's libcrypto.
    for name in names:
        try:
            library = ctypes.CDLL(name)
            library.EVP_CIPHER_CTX_new.restype = ctypes.c_void_p
            library.EVP_CIPHER_CTX_new.argtypes = []
            library.EVP_CIPHER_CTX_free.restype = None
            library.EVP_CIPHER_CTX_free.argtypes = [ctypes.c_void_p]
            library.EVP_aes_256_ctr.restype = ctypes.c_void_p
            library.EVP_aes_256_ctr.argtypes = []
            library.EVP_EncryptInit_ex.argtypes = [
                ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p]
            library.EVP_EncryptUpdate.argtypes = [
                ctypes.c_void_p, ctypes.c_char_p, ctypes.POINTER(ctypes.c_int), ctypes.c_char_p, ctypes.c_int]
            return library
        except (OSError, AttributeError):
            continue
    return None


def _with_openssl(library, key: bytes, counter: bytes, data: bytes) -> bytes:
    context = library.EVP_CIPHER_CTX_new()
    if not context:
        raise MemoryError("EVP_CIPHER_CTX_new")
    try:
        output = ctypes.create_string_buffer(len(data) + 16)
        written = ctypes.c_int()
        if (library.EVP_EncryptInit_ex(context, library.EVP_aes_256_ctr(), None, key, counter) != 1
                or library.EVP_EncryptUpdate(context, output, ctypes.byref(written), data, len(data)) != 1
                or written.value != len(data)):
            raise RuntimeError("OpenSSL AES-256-CTR failed")
        return ctypes.string_at(output, len(data))
    finally:
        library.EVP_CIPHER_CTX_free(context)


def _with_cryptg(key: bytes, counter: bytes, data: bytes) -> bytes:
    # One IGE block with a zero IV is exactly one plain AES block.
    first, zero = int.from_bytes(counter, "big"), bytes(32)
    stream = b"".join(
        cryptg.encrypt_ige(((first + i) % (1 << 128)).to_bytes(16, "big"), key, zero)
        for i in range((len(data) + 15) // 16))[:len(data)]
    return (int.from_bytes(stream, "big") ^ int.from_bytes(data, "big")).to_bytes(len(data), "big")


def aes_ctr(key: bytes, counter: bytes, data: bytes) -> bytes:
    """Encrypt or decrypt: in this mode both are the same operation."""
    if len(key) != 32 or len(counter) != 16:
        raise ValueError("AES-256-CTR needs a 32-byte key and a 16-byte counter")
    if not data:
        return b""
    library = _openssl()
    return _with_openssl(library, key, counter, data) if library else _with_cryptg(key, counter, data)
