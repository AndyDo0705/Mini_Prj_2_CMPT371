# server.py
from prt.protocol import accept

if __name__ == "__main__":
    print("Server starting...")

    conn = accept(9000, loss_prob=0.1, bitflip_prob=0.0)
    print("Server: connection established")

    received = bytearray()
    while True:
        chunk = conn.recv()
        if not chunk:
            break
        received.extend(chunk)
        print("Server got", len(chunk), "bytes")

    print("Server total bytes:", len(received))
    conn.close()
    print("Server closed")
