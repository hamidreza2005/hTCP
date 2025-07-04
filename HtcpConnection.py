from HtcpPacket import HtcpPacket
from utils.PacketFactory import PacketFactory
from utils.Enums import ConnectionState
from utils.logger import  logger
from utils.Exceptions import *
from utils.Timer import Timer
from utils.TimeoutManager import TimeoutManager
from utils.Obfuscator import Obfuscator
import socket
import random
import threading
import time

class HtcpConnection:
    CONNECTION_TIMEOUT = 120.0
    MAX_PAYLOAD_SIZE = 1024
    MAX_RETRY = 10

    u_socket: socket.socket
    factory: PacketFactory
    src: tuple[str,int]
    dest: tuple[str,int]
    state: ConnectionState
    obfuscator: Obfuscator

    def __init__(
            self,
            sock: socket.socket,
            destination: tuple[str,int],
            is_server: bool,
            is_active: bool = True,
            obfuscation_code: int = 0
    ):
        self.u_socket = sock
        self.src = sock.getsockname()
        self.dest = destination
        self.factory = PacketFactory(self.src[1], self.dest[1], obfuscation_code)
        self.state = ConnectionState.INIT
        self.timeout_manager = TimeoutManager()
        self.active = is_active
        self.obfuscator = Obfuscator(obfuscation_code, is_server)
        self.is_server = is_server
        self.next_seq: int = random.randint(0,100000)
        self.next_ack: int = 0

        self.receive_buffer = bytearray()
        self.send_buffer = bytearray()
        self.out_of_order_buffer: dict[int, HtcpPacket] = {}

        self.unacked_packets: dict[int, tuple[HtcpPacket, float, int]] = {}

        self._lock = threading.RLock()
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
        try:
            encrypted_payload = self.obfuscator.encrypt(data_segment)
        except Exception as e:
            logger.error(f"Encryption failed: {e}. Cannot send segment.")
            return

        packet = self.factory.data_packet(self.next_seq, self.next_ack, encrypted_payload)

        self.unacked_packets[self.next_seq] = (packet, time.time(), 0)

        self._send_packet(packet)

        self.next_seq += len(encrypted_payload)

    def _send_packet(self, packet: HtcpPacket):
        if not self.connection_termination_timer.is_active():
            self.connection_termination_timer.start()
        logger.debug(f"[*] Sending packet: {packet}")
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def handle_packet(self, packet: HtcpPacket):
        logger.debug(f"Received This Packet : {packet}")
        with self._lock:
            if packet.RST:
                logger.warning("RST packet received. Terminating connection immediately.")
                self._terminate_connection()
                return

            self.connection_termination_timer.reset()

            if packet.seq_number != self.next_ack:
                self._process_unordered_packet(packet)
                return

            if packet.ACK:
                self._process_ack(packet)

            if self.state == ConnectionState.CONNECTED and packet.FIN:
                self._handle_passive_close_start(packet)
            elif self.state == ConnectionState.FIN_WAIT_1:
                self._handle_fin_wait_1(packet)
            elif self.state == ConnectionState.FIN_WAIT_2:
                self._handle_fin_wait_2(packet)
            elif self.state == ConnectionState.LAST_ACK:
                self._handle_last_ack(packet)

            # --- Process Payload (if connection is still open for receiving) ---
            if packet.payload and self.state in [ConnectionState.CONNECTED, ConnectionState.FIN_WAIT_1, ConnectionState.FIN_WAIT_2]:
                self._process_payload(packet)

    def _process_unordered_packet(self, packet: HtcpPacket):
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

    def _process_ack(self, packet: HtcpPacket):
        acked_seq_nums = [seq for seq in self.unacked_packets if seq < packet.ack_number]
        if acked_seq_nums:
            logger.debug(f"[+] Received ACK for seq up to {packet.ack_number}. Clearing {len(acked_seq_nums)} packets.")
            for seq in acked_seq_nums:
                _, sent_time, _ = self.unacked_packets[seq]
                rtt = time.time() - sent_time
                self.timeout_manager.update_rtt(round(rtt,4))
                self.unacked_packets.pop(seq, None)

    def _handle_passive_close_start(self, packet: HtcpPacket):
        """Handles receiving a FIN in the CONNECTED state."""
        logger.debug("Peer initiated close. Entering CLOSE_WAIT.")
        self.state = ConnectionState.CLOSE_WAIT
        self.next_ack += 1 # Acknowledge the FIN
        self.send_ack()
        # Wake up recv() to return EOF
        self.receive_event.set()

    def _handle_fin_wait_1(self, packet: HtcpPacket):
        if packet.ACK:
            # Peer acknowledged our FIN.
            logger.debug("Peer ACKed our FIN. Entering FIN_WAIT_2.")
            self.state = ConnectionState.FIN_WAIT_2
        if packet.FIN:
            # If they sent their FIN too (simultaneous close or FIN-ACK)
            logger.debug("Peer sent FIN. Entering TIME_WAIT.")
            self.next_ack += 1
            self.send_ack()
            self._start_time_wait()

    def _handle_fin_wait_2(self, packet: HtcpPacket):
        """Handles packets while waiting for the peer's FIN."""
        if packet.FIN:
            logger.debug("Received peer's FIN. Entering TIME_WAIT.")
            self.next_ack += 1
            self.send_ack()
            self._start_time_wait()

    def _handle_last_ack(self, packet: HtcpPacket):
        """Handles the final ACK after we sent our FIN from CLOSE_WAIT."""
        if packet.ACK:
            logger.debug("Received final ACK. Connection is terminated.")
            self._terminate_connection()

    def _process_payload(self, packet: HtcpPacket):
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

    def _start_time_wait(self):
        """Enters the TIME_WAIT state and starts a timer to fully terminate."""
        self.state = ConnectionState.TIME_WAIT
        logger.debug(f"Entering TIME_WAIT for {self.timeout_manager.get_timeout() * 2} seconds.")
        Timer(self.timeout_manager.get_timeout() * 2, self._terminate_connection).start()


    def _resend_unacked_packets(self):
        for seq in self.unacked_packets:
            packet , _, retransmit_count = self.unacked_packets[seq]
            self._send_packet(packet)
            self.unacked_packets[seq] = (packet, time.time(), retransmit_count + 1)

    def _retransmission_worker(self):
        while self.active:
            time.sleep(0.1)

            with self._lock:
                if not self.unacked_packets:
                    continue

                current_time = time.time()
                for seq, (packet, time_sent, retransmit_count) in list(self.unacked_packets.items()):
                    if current_time - time_sent > self.timeout_manager.get_timeout():
                        if retransmit_count == self.MAX_RETRY:
                            logger.debug("[!] Too Many Retransmition, closing the connection")
                            self._terminate_connection()
                            break
                        logger.debug(f"[!] Timeout! Retransmitting packet with Seq={seq}")
                        self._send_packet(packet)
                        self.unacked_packets[seq] = (packet, current_time, retransmit_count + 1)


    def close(self):
        with self._lock:
            if not self.connection_termination_timer.is_active():
                logger.debug(f"No packets for {self.CONNECTION_TIMEOUT} seconds, closing the connection")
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
        if self.obfuscator.is_hybrid():
            packet.set_payload(self.obfuscator.get_public_key_payload())
            self.state = ConnectionState.HANDSHAKING
        self._send_packet(packet)

    def send_syn_packet(self):
        packet = self.factory.syn()

        packet.seq_number = self.next_seq
        self.next_seq += 1
        self._send_packet(packet)

    def send_ack(self, seq_num: int|None = None, ack_num: int|None = None, shadow_payload: bytes|None = None):
        if seq_num is None:
            seq_num = self.next_seq
        if ack_num is None:
            ack_num = self.next_ack
        packet = self.factory.ack(seq_num, ack_num)
        if shadow_payload is not None:
            packet.set_payload(shadow_payload)
        self._send_packet(packet)
        logger.debug(f"[*] Sent ACK for data up to {self.next_ack}")

    def _send_fin(self):
        pkt = self.factory.fin(self.next_seq, self.next_ack)
        self.next_seq += 1
        self._send_packet(pkt)

    def recv(self, size: int) -> bytes:
        self.receive_event.wait()
        if not self.active: return b''
        with self._lock:
            if self.receive_buffer:
                data = self.receive_buffer[:size]
                self.receive_buffer = self.receive_buffer[size:]
                if not self.receive_buffer:
                    self.receive_event.clear()
                return self.obfuscator.decrypt(bytes(data))
            else:
                if self.state not in [ConnectionState.CLOSE_WAIT, ConnectionState.LAST_ACK, ConnectionState.TIME_WAIT, ConnectionState.TERMINATED]:
                    self.receive_event.clear()
                return b''

    def force_close(self):
        packet = self.factory.rst(self.next_seq, self.next_ack)
        self._send_packet(packet)
        self._terminate_connection()

    def is_terminated(self) -> bool:
        return self.state == ConnectionState.TERMINATED

    def _terminate_connection(self):
        with self._lock:
            if not self.active: return
            logger.debug("Connection terminated.")
            self.state = ConnectionState.TERMINATED
            self.active = False
            self.connection_termination_timer.cancel()
            self.receive_event.set()
            self.send_event.set()