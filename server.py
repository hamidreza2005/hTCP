from HtcpSocket import HtcpSocket
import threading

PORT = 5000


def handle_receive(conn):
    while True:
        try:
            data = conn.recv(1024)
            if not data:
                print("Connection closed by client.")
                break
            print(f"\nClient: {data.decode()}\n> ", end="")
        except:
            break

server = HtcpSocket()
server.bind("0.0.0.0",PORT)
server.listen()

conn, addr = server.accept()

threading.Thread(target=handle_receive, args=(conn,), daemon=True).start()

while True:
    message = input("> ")
    if message.lower() == "exit":
        conn.close()
        break
    conn.send_all(message.encode())