from HtcpPacket import HtcpPacket
import random

class PacketFactory:
    src_port: int
    dest_port: int

    def __init__(self,src_port: int, dest_port: int):
        self.dest_port = dest_port
        self.src_port = src_port

    def raw(self) -> HtcpPacket:
        return HtcpPacket(self.src_port, self.dest_port)
    
    # def fin(self) -> HtcpPacket:
    #     packet = self.raw()
    #     packet.FIN = True
    #     return packet

    def rst(self) -> HtcpPacket:
        packet = self.raw()
        packet.RST = True
        packet.seq_number = random.randint(1222, 22222)
        packet.ack_number = random.randint(1222,34444)
        return packet

    def ack(self, ack_num: int, data :bytes = b"") -> HtcpPacket:
        pkt = self.raw()
        pkt.ACK = True

        pkt.seq_number = random.randint(1222,22222)
        pkt.ack_number = ack_num
        return pkt

    def syn(self) -> HtcpPacket:
        pkt = self.raw()
        pkt.SYN = True
        pkt.seq_number = random.randint(1000,10000)
        pkt.ack_number = 0
        return pkt

    def syn_ack(self, ack_number: int) -> HtcpPacket:
        pkt = self.raw()
        pkt.SYN = True
        pkt.ACK = True
        pkt.seq_number = random.randint(1000, 10000)
        pkt.ack_number = ack_number
        return pkt