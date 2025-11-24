# prt/packet.py
from __future__ import annotations
import struct
from dataclasses import dataclass

# Flags (bitfield)
FLAG_SYN = 0x01
FLAG_ACK = 0x02
FLAG_FIN = 0x04
FLAG_DATA = 0x08

# Header:
# seq (u32), ack (u32), flags (u8), rwnd (u16), length (u16)
_HDR_FMT = "!IIBHH"
_HDR_SIZE = struct.calcsize(_HDR_FMT)
MAX_PAYLOAD = 1000  # bytes per segment (tune as you want)

@dataclass
class Packet:
    seq: int = 0
    ack: int = 0
    flags: int = 0
    rwnd: int = 0
    payload: bytes = b""

    def to_bytes(self) -> bytes:
        length = len(self.payload)
        header = struct.pack(_HDR_FMT, self.seq, self.ack, self.flags, self.rwnd, length)
        return header + self.payload

    @staticmethod
    def from_bytes(raw: bytes) -> Packet:
        if len(raw) < _HDR_SIZE:
            raise ValueError("packet too short")
        seq, ack, flags, rwnd, length = struct.unpack(_HDR_FMT, raw[:_HDR_SIZE])
        payload = raw[_HDR_SIZE:_HDR_SIZE + length]
        return Packet(seq=seq, ack=ack, flags=flags, rwnd=rwnd, payload=payload)
