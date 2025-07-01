from HtcpSocket import HtcpSocket

PORT = 5000

server = HtcpSocket()
server.bind("0.0.0.0",PORT)
server.listen()

conn, addr = server.accept()

print(conn)
print(addr)