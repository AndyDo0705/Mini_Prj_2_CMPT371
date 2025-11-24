# prt/channel.py
from __future__ import annotations
import random

class UnreliableChannel:
    """
    Wrap socket send/recv to simulate loss and bit flips.
    """
    def __init__(self, loss_prob=0.0, bitflip_prob=0.0, rng_seed=None):
        self.loss_prob = loss_prob
        self.bitflip_prob = bitflip_prob
        self.rng = random.Random(rng_seed)

    def maybe_drop(self) -> bool:
        return self.rng.random() < self.loss_prob

    def maybe_bitflip(self, data: bytes) -> bytes:
        if self.rng.random() >= self.bitflip_prob or not data:
            return data
        i = self.rng.randrange(len(data))
        flipped = bytes([data[i] ^ 0xFF])
        return data[:i] + flipped + data[i+1:]

    def udt_send(self, sock, data: bytes, addr):
        if self.maybe_drop():
            return 0  # dropped
        data = self.maybe_bitflip(data)
        return sock.sendto(data, addr)

    def udt_recv(self, sock, bufsize=2048):
        data, addr = sock.recvfrom(bufsize)
        if self.maybe_drop():
            return None, addr  # pretend it never arrived
        data = self.maybe_bitflip(data)
        return data, addr
