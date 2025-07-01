from HtcpSocket import HtcpSocket

PORT = 5000
HOST = "127.0.0.1"

server = HtcpSocket()
conn = server.connect(HOST,PORT)

while True:
    input("> ")

