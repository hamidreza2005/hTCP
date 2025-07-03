import struct
import base64

class HtcpPacket:
    def __init__(self, source_port: int, dest_port: int, data: bytes = bytes()):
        self.src_port = source_port
        self.dest_port = dest_port
        self.seq_number = 0
        self.ack_number = 0
        self.receive_window = 4096
        self.encryption_code = 0
        self.payload_length = len(data)

        self.ACK = False
        self.FIN = False
        self.SYN = False
        self.RST = False

        self.payload = data

    def to_bytes(self) -> bytes:
        flags = (
            (self.ACK << 3) |
            (self.FIN << 2) |
            (self.SYN << 1) |
            (self.RST)
        )

        header = struct.pack(
            '!HHIIIIBB',
            self.src_port,
            self.dest_port,
            self.seq_number,
            self.ack_number,
            self.receive_window,
            self.payload_length,
            self.encryption_code,
            flags
        )
        return header + self.payload

    @staticmethod
    def from_bytes(packet_bytes: bytes):
        header_size = struct.calcsize('!HHIIIIBB')
        header = packet_bytes[:header_size]
        payload = packet_bytes[header_size:]

        (
            src_port,
            dest_port,
            seq_number,
            ack_number,
            receive_window,
            payload_length,
            encryption_code,
            flags
        ) = struct.unpack('!HHIIIIBB', header)

        pkt = HtcpPacket(src_port, dest_port, payload)
        pkt.seq_number = seq_number
        pkt.ack_number = ack_number
        pkt.receive_window = receive_window
        pkt.payload_length = payload_length
        pkt.encryption_code = encryption_code

        pkt.ACK = bool((flags >> 3) & 1)
        pkt.FIN = bool((flags >> 2) & 1)
        pkt.SYN = bool((flags >> 1) & 1)
        pkt.RST = bool(flags & 1)

        return pkt

    def decode_data(self):
        decoded_payload = self.payload.decode()
        if self.encryption_code == 0:
            return decoded_payload
        elif self.encryption_code == 1:
            return base64.b64decode(decoded_payload)
        else:
            return None

    def set_payload(self, payload: bytes):
        self.payload = payload
        self.payload_length = len(payload)

    def __str__(self):
        flag_parts = []
        if self.SYN:
            flag_parts.append("SYN")
        if self.ACK:
            flag_parts.append("ACK")
        if self.FIN:
            flag_parts.append("FIN")
        if self.RST:
            flag_parts.append("RST")

        flags_str = f"[{','.join(flag_parts)}]" if flag_parts else "[]"

        info = (
            f"HtcpPacket({self.src_port} > {self.dest_port}) {flags_str} "
            f"Seq={self.seq_number} "
        )

        if self.ACK:
            info += f"Ack={self.ack_number} "

        info += f"Win={self.receive_window} Len={self.payload_length}"

        if self.payload:
            payload_preview = repr(self.payload[:30])
            if len(self.payload) > 30:
                payload_preview = payload_preview[:-1] + "...'"
            info += f" Payload={payload_preview}"

        return info