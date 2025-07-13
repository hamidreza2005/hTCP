from HtcpSocket import HtcpSocket
import threading
import time
PORT = 5000

def handle_receive(conn):
    i = 0
    while True:
        try:
            time.sleep(1)
            i += 1
            if i % 4 == 0:
                data = conn.recv(1024)
                if not data:
                    print("Connection closed by client.")
                    break
                print("\r" + " " * 80 + "\r", end="")
                print(f"Client: {data.decode()}")
                print("> ", end="", flush=True)
        except:
            break

server = HtcpSocket()
server.bind(("0.0.0.0", PORT))
server.listen()

conn, addr = server.accept()

threading.Thread(target=handle_receive, args=(conn,), daemon=True).start()

while True:
    message = input("> ")
    if message.lower() == "exit":
        conn.close()
        continue
    if message.lower() == "rst":
        conn.force_close()
        continue
    conn.send_all(message.encode())