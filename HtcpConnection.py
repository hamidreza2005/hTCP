from HtcpPacket import HtcpPacket
from utils.PacketFactory import PacketFactory
from utils.Enums import ConnectionState
from utils.logger import  logger
from utils.Exceptions import *
from utils.Timer import Timer
import socket
import random
import threading
import time

class HtcpConnection:
    RETRANSMISSION_TIMEOUT = 3.0
    CONNECTION_TIMEOUT = 120.0
    MAX_PAYLOAD_SIZE = 1024

    u_socket: socket.socket
    factory: PacketFactory
    src: tuple[str,int]
    dest: tuple[str,int]
    state: ConnectionState

    def __init__(self, sock: socket.socket, destination: tuple[str,int], is_active: bool = True):
        self.u_socket = sock
        self.src = sock.getsockname()
        self.dest = destination
        self.factory = PacketFactory(self.src[1], self.dest[1])
        self.state = ConnectionState.INIT
        self.active = is_active

        self.next_seq: int = random.randint(0,100000)
        self.next_ack: int = 0

        self.receive_buffer = bytearray()
        self.send_buffer = bytearray()
        self.frag_buffer = bytearray()
        self.out_of_order_buffer: dict[int, HtcpPacket] = {}

        self.unacked_packets: dict[int, tuple[HtcpPacket, float]] = {}

        self._lock = threading.Lock()
        self.receive_event = threading.Event()
        self.send_event = threading.Event()
        self.send_thread = threading.Thread(target=self._send_from_buffer, daemon= True)

        self.connection_termination_timer = Timer(self.CONNECTION_TIMEOUT, self.close)
        self.duplicate_ack_counter = 0

        self.retransmission_thread = threading.Thread(target=self._retransmission_worker, daemon=True)

        if self.active:
            self.retransmission_thread.start()
            self.send_thread.start()
            self.connection_termination_timer.start()


    def set_initial_ack_number(self, ack_num: int):
        with self._lock:
            self.next_ack = ack_num

    def _send_segment(self, data_segment: bytes):
        """
        This method MUST be called within a `with self._lock:` block.
        """
        packet = self.factory.data_packet(self.next_seq, self.next_ack, data_segment)

        self.unacked_packets[self.next_seq] = (packet, time.time())

        self._send_packet(packet)

        self.next_seq += len(data_segment)

    def _send_packet(self, packet: HtcpPacket):
        if not self.connection_termination_timer.is_active():
            self.connection_termination_timer.start()
        print(f"[*] Sending packet: {packet}")
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def handle_packet(self, packet: HtcpPacket):
        logger.debug(f"Received This Packet : {packet}")
        with self._lock:
            self.connection_termination_timer.reset()

            if packet.seq_number != self.next_ack:
                self._handle_unordered_packet(packet)
                return

            if packet.FIN:
                self.state = ConnectionState.CLOSE_WAIT
                self.next_ack += 1
                packet = self.factory.ack(self.next_seq, self.next_ack)
                self._send_packet(packet)
                return

            if packet.ACK:
                self.duplicate_ack_counter = 0

                acked_seq_nums = [seq for seq in self.unacked_packets if seq < packet.ack_number]

                if acked_seq_nums:
                    logger.debug(
                        f"[+] Received ACK for seq up to {packet.ack_number}. Clearing {len(acked_seq_nums)} packets."
                    )
                    for seq in acked_seq_nums:
                        del self.unacked_packets[seq]

                if self.state == ConnectionState.FIN_WAIT_1:
                    packet = self.factory.ack(self.next_seq, self.next_ack)
                    self._send_packet(packet)
                    self.next_seq += 1
                    self.state = ConnectionState.FIN_WAIT_2
                elif self.state == ConnectionState.FIN_WAIT_2:
                    print("Final Closing")

            if packet.payload:
                self._handle_payload(packet)

    def _handle_unordered_packet(self, packet: HtcpPacket):
        if packet.ACK and packet.seq_number < self.next_ack:
            self.duplicate_ack_counter += 1
            logger.debug(
                f"[!] Received old duplicate packet Seq={packet.seq_number}, {self.duplicate_ack_counter} times. Discarding."
            )
            if self.duplicate_ack_counter == 3:
                self._resend_unacked_packets()
                self.duplicate_ack_counter = 0

        elif packet.ACK and packet.payload and packet.seq_number > self.next_ack:
            logger.debug(f"[!] Received out-of-order packet Seq={packet.seq_number}. Storing it.")
            if packet.seq_number not in self.out_of_order_buffer:
                self.out_of_order_buffer[packet.seq_number] = packet
            self.send_ack()
        else:
            logger.warning(f"wrong seq number Packet: {packet}")

    def _handle_payload(self, packet: HtcpPacket):
        logger.debug(f"[+] Received correct in-order packet with Seq={packet.seq_number}")
        self.receive_buffer.extend(packet.payload)
        self.next_ack += len(packet.payload)

        while self.next_ack in self.out_of_order_buffer:
            next_packet = self.out_of_order_buffer.pop(self.next_ack)
            logger.debug(f"[+] Pulled packet Seq={next_packet.seq_number} from out-of-order buffer.")
            self.receive_buffer.extend(next_packet.payload)
            self.next_ack += len(next_packet.payload)

        self.receive_event.set()

        self.send_ack()

    def _resend_unacked_packets(self):
        for seq in self.unacked_packets:
            packet , _ = self.unacked_packets[seq]
            self._send_packet(packet)
            self.unacked_packets[seq] = (packet,time.time())

    def _retransmission_worker(self):
        while self.active:
            time.sleep(0.1)

            with self._lock:
                if not self.unacked_packets:
                    continue

                current_time = time.time()
                for seq, (packet, time_sent) in list(self.unacked_packets.items()):
                    if current_time - time_sent > self.RETRANSMISSION_TIMEOUT:
                        logger.debug(f"[!] Timeout! Retransmitting packet with Seq={seq}")
                        self._send_packet(packet)
                        self.unacked_packets[seq] = (packet, current_time)


    def close(self):
        with self._lock:
            if self.state == ConnectionState.CONNECTED:
                # Active Close
                logger.debug("Initiating active close...")
                self.state = ConnectionState.FIN_WAIT_1
                # Wait for buffers to clear before sending FIN
                while self.send_buffer or self.unacked_packets:
                    self._lock.release()
                    time.sleep(0.1)
                    self._lock.acquire()
                self._send_fin()
            elif self.state == ConnectionState.CLOSE_WAIT:
                # Completing a Passive Close
                logger.debug("Completing passive close, entering LAST_ACK.")
                self.state = ConnectionState.LAST_ACK
                while self.send_buffer or self.unacked_packets:
                    self._lock.release()
                    time.sleep(0.1)
                    self._lock.acquire()
                self._send_fin()
            else:
                logger.warning(f"close() called in unhandled state: {self.state}")

    def set_src(self, src: tuple[str,int]):
        self.src = src
        self.factory.src_port = src[1]

    def _send_from_buffer(self):
        while self.active:
            self.send_event.wait()
            with self._lock:
                while self.send_buffer:
                    segment_size = min(len(self.send_buffer), self.MAX_PAYLOAD_SIZE)
                    segment = self.send_buffer[:segment_size]

                    self.send_buffer = self.send_buffer[segment_size:]

                    self._send_segment(bytes(segment))
                self.send_event.clear()


    def send_all(self, data: bytes):
        if self.state != ConnectionState.CONNECTED:
            raise ConnectionErr("Sending Data on non connected pipe")

        with self._lock:
            self.send_buffer.extend(data)
            self.send_event.set()

    def send_syn_ack_packet(self, peer_seq_num: int):
        self.set_initial_ack_number(peer_seq_num + 1)
        packet = self.factory.syn_ack(self.next_ack)
        packet.seq_number = self.next_seq
        self.next_seq += 1
        self._send_packet(packet)

    def send_syn_packet(self):
        packet = self.factory.syn()
        packet.seq_number = self.next_seq
        self.next_seq += 1
        self._send_packet(packet)

    def send_ack(self, seq_num: int|None = None, ack_num: int|None = None):
        if seq_num is None:
            seq_num = self.next_seq
        if ack_num is None:
            ack_num = self.next_ack
        packet = self.factory.ack(seq_num, ack_num)
        self._send_packet(packet)
        logger.debug(f"[*] Sent ACK for data up to {self.next_ack}")

    def _send_fin(self):
        pkt = self.factory.fin(self.next_seq, self.next_ack)
        self.next_seq += 1
        self._send_packet(pkt)

    def recv(self, size: int) -> bytes:
        self.receive_event.wait()
        with self._lock:
            if not self.receive_buffer:
                self.receive_event.clear()
                return b''

            data = self.receive_buffer[0:size]
            del self.receive_buffer[0:size]

            if not self.receive_buffer:
                self.receive_event.clear()

            return bytes(data)

    def force_close(self):
        packet = self.factory.rst()
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def is_terminated(self) -> bool:
        return self.state == ConnectionState.TERMINATED