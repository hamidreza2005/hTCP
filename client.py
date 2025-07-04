from HtcpSocket import HtcpSocket
import threading
from utils.Obfuscator import Obfuscator

PORT = 5000
HOST = "127.0.0.1"

def handle_receive(sock):
    while True:
        try:
            data = sock.recv(1024)
            if not data:
                print("Connection closed by server.")
                break
            print(f"\nServer: {data.decode()}\n> ", end="")
        except:
            break

server = HtcpSocket()
client = server.connect((HOST,PORT), obfuscation_code= Obfuscator.HYBRID_ENCRYPTION)

threading.Thread(target=handle_receive, args=(client,), daemon=True).start()

while True:
    message = input("> ")
    if message.lower() == "exit":
        client.close()
        break

    if message.lower() == "rst":
        client.force_close()
        continue
    client.send_all(message.encode())

