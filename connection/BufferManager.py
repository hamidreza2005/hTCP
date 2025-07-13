from HtcpPacket import HtcpPacket

class BufferManager:
    def __init__(self):
        self.receive_buffer = bytearray()
        self.send_buffer = bytearray()
        self.out_of_order_buffer: dict[int, HtcpPacket] = {}

    def add_to_send_buffer(self, data: bytes):
        self.send_buffer.extend(data)

    def add_to_receive_buffer(self, data: bytes):
        self.receive_buffer.extend(data)

    def pop_receive_buffer(self, size: int) -> bytes:
        data = self.receive_buffer[:size]
        self.receive_buffer = self.receive_buffer[size:]
        return data

    def pop_send_buffer(self, size: int) -> bytes:
        data = self.send_buffer[:size]
        self.send_buffer = self.send_buffer[size:]
        return data

    def receive_buffer_not_empty(self) -> bool:
        return bool(self.receive_buffer)

    def send_buffer_not_empty(self) -> bool:
        return bool(self.send_buffer)

    def get_send_buffer_length(self) -> int:
        return len(self.send_buffer)

    def get_receive_buffer_length(self) -> int:
        return len(self.receive_buffer)

    def is_out_of_order(self, seq_num: int) -> bool:
        return seq_num in self.out_of_order_buffer

    def add_to_out_of_order_buffer(self, packet: HtcpPacket):
        self.out_of_order_buffer[packet.seq_number] = packet