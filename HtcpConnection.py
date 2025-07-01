from HtcpPacket import HtcpPacket
from PacketFactory import PacketFactory
from Enums import ConnectionState
from logger import  logger
from Exceptions import *
import socket

class HtcpConnection:
    u_socket: socket.socket
    factory: PacketFactory
    src: tuple[str,int]
    dest: tuple[str,int]
    state: ConnectionState

    def __init__(self, sock: socket.socket, destination: tuple[str,int]):
        self.u_socket = sock
        self.src = sock.getsockname()
        self.dest = destination
        self.factory = PacketFactory(self.src[1], self.dest[1])
        self.state = ConnectionState.INIT

    def set_src(self, src: tuple[str,int]):
        self.src = src

    def send_all(self, payload: bytes):
        if self.state != ConnectionState.CONNECTED:
            raise ConnectionErr("Sending Data on non connected pipe")

        packet = self.factory.ack(10000,payload)
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def handle_packet(self, packet: HtcpPacket):
        print("Received This Packet, Don't know what to do with it:")
        print(packet)

        if packet.RST:
            logger.debug("Received RST Packet, Terminating the connection")
            self.state = ConnectionState.TERMINATED
            exit()

    def send_syn_ack_packet(self):
        packet = self.factory.syn_ack(100)
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def send_syn_packet(self):
        packet = self.factory.syn()
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def send_ack(self, ack_num: int):
        packet = self.factory.ack(ack_num)
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def receive(self):
        pass

    def close(self):
        pass

    def force_close(self):
        packet = self.factory.rst()
        self.u_socket.sendto(packet.to_bytes(), self.dest)