# prt/protocol.py
from __future__ import annotations
import socket
import threading
import time
import collections
from dataclasses import dataclass
from typing import Optional, Tuple

from .packet import Packet, FLAG_SYN, FLAG_ACK, FLAG_FIN, FLAG_DATA, MAX_PAYLOAD
from .channel import UnreliableChannel

TIMEOUT = 0.3  # 300 ms timer :contentReference[oaicite:4]{index=4}
SND_WIN_FIXED = 32   # sender protocol max window (packets)
# receiver buffer capacity (packets) :contentReference[oaicite:5]{index=5}
RBUF_SIZE = 64
MAX_CWND = 64


@dataclass
class ConnState:
    addr: Tuple[str, int]
    established: bool = False
    closing: bool = False


class PRTConnection:
    def __init__(self, sock: socket.socket, channel: UnreliableChannel, peer_addr):
        self.sock = sock
        self.ch = channel
        self.peer = peer_addr

        # sender vars (GBN) :contentReference[oaicite:6]{index=6}
        self.base = 0
        self.next_seq = 0
        self.buffer = {}   # seq -> Packet
        self.timer_lock = threading.Lock()
        self.timer_start = None

        # flow + congestion control :contentReference[oaicite:7]{index=7}
        self.rwnd_curr = RBUF_SIZE
        self.cwnd = 1

        # receiver vars :contentReference[oaicite:8]{index=8}
        self.expected_seq = 0
        self.recv_queue = collections.deque()
        self.in_buffer = 0

        self.closed = False

        self.ack_thread = threading.Thread(
            target=self._ack_listener, daemon=True)
        self.ack_thread.start()

        self.retx_thread = threading.Thread(
            target=self._retransmit_worker, daemon=True)
        self.retx_thread.start()

    # ---------- timer helpers ----------
    def _start_timer(self):
        with self.timer_lock:
            self.timer_start = time.time()

    def _stop_timer(self):
        with self.timer_lock:
            self.timer_start = None

    def _timer_expired(self) -> bool:
        with self.timer_lock:
            if self.timer_start is None:
                return False
            return (time.time() - self.timer_start) >= TIMEOUT

    # ---------- congestion control ----------
    def _maybe_increase_cwnd_on_ack(self):
        # Additive increase ~ +1 per RTT/window success :contentReference[oaicite:9]{index=9}
        if self.cwnd < MAX_CWND:
            self.cwnd += 1

    def _on_loss_timeout(self):
        self.cwnd = 1  # reset on loss :contentReference[oaicite:10]{index=10}

    # ---------- public API ----------
    def send(self, data: bytes):
        """
        Blocking send(). Segments into packets and uses GBN.
        """
        offset = 0
        while offset < len(data):
            # window = min(fixed, cwnd, rwnd) :contentReference[oaicite:11]{index=11}
            window = min(SND_WIN_FIXED, self.cwnd, self.rwnd_curr)

            # block if window full
            while self.next_seq >= self.base + window:
                if self.closed:
                    raise RuntimeError("connection closed during send")
                time.sleep(0.005)

            chunk = data[offset: offset + MAX_PAYLOAD]
            pkt = Packet(seq=self.next_seq, ack=0, flags=FLAG_DATA,
                         rwnd=0, payload=chunk)

            self.buffer[self.next_seq] = pkt
            self._udt_send(pkt)

            if self.base == self.next_seq:
                self._start_timer()

            self.next_seq += 1
            offset += len(chunk)

        # wait for all outstanding acks
        while self.base != self.next_seq and not self.closed:
            time.sleep(0.01)

    def recv(self, max_len=4096) -> bytes:
        """
        Blocking recv(): waits until at least one full segment is available
        or connection closed. :contentReference[oaicite:12]{index=12}
        """
        while not self.recv_queue and not self.closed:
            time.sleep(0.005)

        if not self.recv_queue:
            return b""

        data = self.recv_queue.popleft()
        self.in_buffer -= 1
        return data[:max_len]

    def close(self):
        if self.closed:
            return
        # send FIN, wait for ACK, then wait peer FIN
        fin = Packet(seq=self.next_seq, flags=FLAG_FIN,
                     ack=0, rwnd=0, payload=b"")
        self._udt_send(fin)

        # best-effort wait a bit for graceful close
        t0 = time.time()
        while time.time() - t0 < 2.0 and not self.closed:
            time.sleep(0.01)

        self.closed = True
        try:
            self.sock.close()
        except OSError:
            pass

    # ---------- internal send/recv ----------
    def _udt_send(self, pkt: Packet):
        raw = pkt.to_bytes()
        self.ch.udt_send(self.sock, raw, self.peer)

    def _send_ack(self):
        rwnd = max(0, RBUF_SIZE - self.in_buffer)
        ackpkt = Packet(seq=0, ack=self.expected_seq, flags=FLAG_ACK,
                        rwnd=rwnd, payload=b"")
        self._udt_send(ackpkt)

    def _ack_listener(self):
        self.sock.settimeout(0.05)
        while not self.closed:
            try:
                raw, addr = self.ch.udt_recv(self.sock)
                if raw is None:
                    continue
                pkt = Packet.from_bytes(raw)
                if pkt.flags & FLAG_ACK:
                    # update flow control window
                    self.rwnd_curr = pkt.rwnd

                    # cumulative ACK k: ack all seq < k :contentReference[oaicite:13]{index=13}
                    if pkt.ack > self.base:
                        old_base = self.base
                        self.base = pkt.ack
                        for s in range(old_base, self.base):
                            self.buffer.pop(s, None)

                        if self.base == self.next_seq:
                            self._stop_timer()
                            self._maybe_increase_cwnd_on_ack()
                        else:
                            self._start_timer()

                elif pkt.flags & FLAG_DATA:
                    # receiver logic: GBN in-order delivery :contentReference[oaicite:14]{index=14}
                    if pkt.seq == self.expected_seq:
                        if self.in_buffer < RBUF_SIZE:
                            self.recv_queue.append(pkt.payload)
                            self.in_buffer += 1
                            self.expected_seq += 1
                        # if buffer full, still ACK last in-order arrival
                        self._send_ack()
                    else:
                        # discard out-of-order, re-ACK expected_seq
                        self._send_ack()

                elif pkt.flags & FLAG_FIN:
                    # ACK peer FIN and close
                    finack = Packet(seq=0, ack=pkt.seq + 1,
                                    flags=FLAG_ACK, rwnd=0)
                    self._udt_send(finack)
                    self.closed = True

            except socket.timeout:
                continue
            except OSError:
                break

    def _retransmit_worker(self):
        while not self.closed:
            if self._timer_expired():
                # timeout => retransmit base..next_seq-1 :contentReference[oaicite:15]{index=15}
                self._on_loss_timeout()
                for s in range(self.base, self.next_seq):
                    pkt = self.buffer.get(s)
                    if pkt:
                        self._udt_send(pkt)
                self._start_timer()
            time.sleep(0.005)


# ---------- connection management ----------
def connect(server_ip: str, server_port: int,
            loss_prob=0.0, bitflip_prob=0.0) -> PRTConnection:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    ch = UnreliableChannel(loss_prob, bitflip_prob)
    peer = (server_ip, server_port)

    x = 0  # initial client seq
    syn = Packet(seq=x, flags=FLAG_SYN)
    ch.udt_send(sock, syn.to_bytes(), peer)

    sock.settimeout(1.0)
    while True:
        raw, addr = ch.udt_recv(sock)
        if raw is None:
            ch.udt_send(sock, syn.to_bytes(), peer)
            continue
        pkt = Packet.from_bytes(raw)
        if (pkt.flags & FLAG_SYN) and (pkt.flags & FLAG_ACK) and pkt.ack == x + 1:
            y = pkt.seq
            ack = Packet(seq=x + 1, ack=y + 1, flags=FLAG_ACK)
            ch.udt_send(sock, ack.to_bytes(), peer)
            conn = PRTConnection(sock, ch, peer)
            conn.base = x + 1
            conn.next_seq = x + 1
            conn.expected_seq = y + 1
            return conn


def accept(listen_port: int,
           loss_prob=0.0, bitflip_prob=0.0) -> PRTConnection:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("", listen_port))
    ch = UnreliableChannel(loss_prob, bitflip_prob)

    sock.settimeout(0.2)
    y = 100  # initial server seq

    while True:
        try:
            raw, addr = ch.udt_recv(sock)
            if raw is None:
                continue
            pkt = Packet.from_bytes(raw)
            if pkt.flags & FLAG_SYN:
                x = pkt.seq
                synack = Packet(seq=y, ack=x + 1, flags=FLAG_SYN | FLAG_ACK)
                ch.udt_send(sock, synack.to_bytes(), addr)

                # wait final ACK
                t0 = time.time()
                while time.time() - t0 < 2.0:
                    raw2, addr2 = ch.udt_recv(sock)
                    if raw2 is None:
                        continue
                    pkt2 = Packet.from_bytes(raw2)
                    if (pkt2.flags & FLAG_ACK) and pkt2.ack == y + 1:
                        conn = PRTConnection(sock, ch, addr)
                        conn.base = y + 1
                        conn.next_seq = y + 1
                        conn.expected_seq = x + 1
                        return conn
        except socket.timeout:
            continue
