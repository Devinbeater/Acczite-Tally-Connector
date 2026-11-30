# Test helper: accepts a connection, waits, then resets it. Stands in for a Tally address
# that is still answering slowly (or failing) after the user has changed the address.
import socket, struct, sys, threading, time

port = int(sys.argv[1]) if len(sys.argv) > 1 else 47960
delay = float(sys.argv[2]) if len(sys.argv) > 2 else 4.0

srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", port))
srv.listen(16)
print(f"slow-reset server on 127.0.0.1:{port}, delay {delay}s", flush=True)

def handle(conn):
    try:
        conn.settimeout(delay + 5)
        try:
            conn.recv(65536)
        except Exception:
            pass
        time.sleep(delay)
        conn.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))  # RST on close
    finally:
        conn.close()

while True:
    c, _ = srv.accept()
    threading.Thread(target=handle, args=(c,), daemon=True).start()
