from HtcpPacket import HtcpPacket
from PacketFactory import PacketFactory
from Enums import ConnectionState
import socket

class HtcpConnection:
    u_socket: socket.socket
    factory: PacketFactory
    src: tuple[str,int]
    dest: tuple[str,int]
    state: ConnectionState

    def __init__(self,sock: socket.socket, destination: tuple[str,int]):
        self.u_socket = sock
        self.src = sock.getsockname()
        self.dest = destination
        self.factory = PacketFactory(self.src[1], self.dest[1])
        self.state = ConnectionState.INIT

    def send_all(self, payload: bytes):
        pass

    def handle_packet(self, packet: HtcpPacket):
        pass

    def send_syn_ack_packet(self):
        packet = self.factory.syn_ack(100)
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def receive(self):
        pass

    def close(self):
        pass

    def force_close(self):
        pass