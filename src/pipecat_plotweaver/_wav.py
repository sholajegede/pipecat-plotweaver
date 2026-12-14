"""Decode the WAV files Plotweaver returns for whole-file speech."""

import struct
from dataclasses import dataclass


@dataclass
class DecodedWav:
    """Mono 16-bit PCM from a WAV file."""

    sample_rate: int
    pcm: bytes


def decode_wav(data: bytes) -> DecodedWav:
    """Decode a 16-bit PCM WAV file to mono PCM, walking its chunks for ``fmt `` and ``data``."""
    if len(data) < 12 or data[:4] != b"RIFF" or data[8:12] != b"WAVE":
        raise ValueError("Plotweaver returned audio that is not a WAV file")
    channels = sample_rate = bits = 0
    offset = 12
    while offset + 8 <= len(data):
        chunk_id = data[offset : offset + 4]
        (size,) = struct.unpack_from("<I", data, offset + 4)
        body = offset + 8
        if chunk_id == b"fmt ":
            channels, sample_rate = struct.unpack_from("<HI", data, body + 2)
            (bits,) = struct.unpack_from("<H", data, body + 14)
        elif chunk_id == b"data":
            if bits != 16:
                raise ValueError(f"Plotweaver returned {bits}-bit WAV; expected 16-bit")
            end = min(body + size, len(data))
            pcm = data[body : end - (end - body) % (2 * channels)]
            if channels > 1:
                frame = 2 * channels
                pcm = b"".join(pcm[i : i + 2] for i in range(0, len(pcm), frame))
            return DecodedWav(sample_rate=sample_rate, pcm=pcm)
        offset = body + size + (size % 2)
    raise ValueError("Plotweaver returned a WAV file without audio data")
