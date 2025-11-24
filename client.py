# client.py
from prt.protocol import connect

if __name__ == "__main__":
    conn = connect("127.0.0.1", 9000, loss_prob=0.1, bitflip_prob=0.0)
    print("Client: connected")

    msg = b"hello reliable pipelined world! " * 200
    conn.send(msg)
    print("Client sent", len(msg), "bytes")

    conn.close()
    print("Client closed")
