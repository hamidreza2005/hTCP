from Events.ConnectionTerminated import ConnectionTerminated
from HtcpPacket import HtcpPacket
from utils.PacketFactory import PacketFactory
from utils.Enums import ConnectionState
from utils.logger import  logger
from utils.Exceptions import *
from utils.Timer import Timer
from connection.TimeoutManager import TimeoutManager
from connection.Obfuscator import Obfuscator
from connection.BufferManager import BufferManager
import socket
import random
import threading
import time
import queue

class HtcpConnection:
    CONNECTION_TIMEOUT = 120.0
    MAX_SEGMENT_SIZE = 1024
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
            event_queue: queue.Queue,
            is_active: bool = True,
            obfuscation_code: int = 0,
            window_size = 4096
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
        self.buffer_manager = BufferManager()
        self.unacked_packets: dict[int, tuple[HtcpPacket, float, int]] = {}
        self.initial_window_size = window_size
        self.peer_window_size = 0
        self.duplicate_ack_counter = 0
        self.event_queue = event_queue
        self.congestion_window_size = self.MAX_SEGMENT_SIZE * 5

        # threads and Events
        self._lock = threading.RLock()
        self.receive_event = threading.Event()
        self.send_event = threading.Event()
        self.send_thread = threading.Thread(target=self._send_from_buffer, daemon= True)

        # timers
        self.connection_termination_timer = Timer(self.CONNECTION_TIMEOUT, self.close)
        self.window_prober_timer = Timer(3.0, self._send_window_prober)

        self.retransmission_thread = threading.Thread(target=self._retransmission_worker, daemon=True)
        self._close_event = threading.Event()

        if self.active:
            self.retransmission_thread.start()
            self.send_thread.start()
            self.connection_termination_timer.start()


    def sync_with_peer_by_syn(self, pkt: HtcpPacket):
        with self._lock:
            self.next_ack = pkt.seq_number + 1
            self.peer_window_size = pkt.receive_window

    def handle_packet(self, packet: HtcpPacket):
        logger.debug(f"Received This Packet : {packet}")
        with self._lock:

            if packet.RST:
                logger.warning("RST packet received. Terminating connection immediately.")
                self._terminate_connection()
                return

            self.connection_termination_timer.reset()

            if packet.obfuscation_code != self.obfuscator.get_obfuscation_code():
                self._send_rst()
                return

            if packet.seq_number != self.next_ack:
                self._process_unordered_packet(packet)
                return

            if packet.WP:
                self.send_ack()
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
                self.congestion_window_size /= 2

        elif packet.ACK and packet.payload and packet.seq_number > self.next_ack:
            logger.debug(f"[!] Received out-of-order packet Seq={packet.seq_number}. Storing it.")
            if not self.buffer_manager.is_out_of_order(packet.seq_number):
                self.buffer_manager.add_to_out_of_order_buffer(packet)
            self.send_ack()
        else:
            logger.warning(f"wrong seq number Packet: {packet}, Desired Seq Number: {self.next_seq}")

    def _process_ack(self, packet: HtcpPacket):
        if self.peer_window_size == 0 and packet.receive_window != 0:
            self.peer_window_size = packet.receive_window
            self.send_event.set()
            self.window_prober_timer.cancel()
        elif packet.receive_window == 0:
            self.peer_window_size = packet.receive_window
            self.window_prober_timer.start()
        else:
            self.peer_window_size = packet.receive_window

        acked_seq_nums = [seq for seq in self.unacked_packets if seq <= packet.ack_number]
        if acked_seq_nums:
            logger.debug(f"[+] Received ACK for seq up to {packet.ack_number}. Clearing {len(acked_seq_nums)} packets.")
            for seq in acked_seq_nums:
                _, sent_time, _ = self.unacked_packets[seq]
                rtt = time.time() - sent_time
                self.timeout_manager.update_rtt(round(rtt,4))
                self.unacked_packets.pop(seq, None)
                self.congestion_window_size += self.MAX_SEGMENT_SIZE

    def _handle_passive_close_start(self, packet: HtcpPacket):
        logger.debug("Peer initiated close. Entering CLOSE_WAIT.")
        self.state = ConnectionState.CLOSE_WAIT
        self.next_ack += 1
        self.send_ack()
        self._send_fin()
        self.receive_event.set()

    def _handle_fin_wait_1(self, packet: HtcpPacket):
        if packet.ACK:
            logger.debug("Peer ACKed our FIN. Entering FIN_WAIT_2.")
            self.state = ConnectionState.FIN_WAIT_2
        if packet.FIN:
            self._handle_fin_wait_2(packet)

    def _handle_fin_wait_2(self, packet: HtcpPacket):
        if packet.FIN:
            logger.debug("Received peer's FIN. Entering TIME_WAIT.")
            self.next_ack += 1
            self.send_ack()
            self._start_time_wait()

    def _handle_last_ack(self, packet: HtcpPacket):
        if packet.ACK:
            logger.debug("Received final ACK. Connection is terminated.")
            self._terminate_connection()

    def _process_payload(self, packet: HtcpPacket):
        logger.debug(f"[+] Received correct in-order packet with Seq={packet.seq_number}")
        if packet.payload_length > self.get_current_window_size():
            self.send_ack()
            return

        self.buffer_manager.add_to_receive_buffer(packet.payload)
        self.next_ack += len(packet.payload)

        while self.next_ack in self.buffer_manager.out_of_order_buffer:
            next_packet = self.buffer_manager.out_of_order_buffer.pop(self.next_ack)
            logger.debug(f"[+] Pulled packet Seq={next_packet.seq_number} from out-of-order buffer.")
            self.buffer_manager.add_to_receive_buffer(next_packet.payload)
            self.next_ack += len(next_packet.payload)
        self.receive_event.set()
        self.send_ack()

    def _start_time_wait(self):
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
                            logger.debug("[!] Too Many Retransmission, closing the connection")
                            self._terminate_connection()
                            break
                        logger.debug(f"[!] Timeout! Retransmitting packet with Seq={seq}")
                        self.congestion_window_size = self.MAX_SEGMENT_SIZE
                        self._send_packet(packet)
                        self.unacked_packets[seq] = (packet, current_time, retransmit_count + 1)

    def set_src(self, src: tuple[str,int]):
        self.src = src
        self.factory.src_port = src[1]

    def _send_from_buffer(self):
        while self.active:
            self.send_event.wait()
            with self._lock:

                while self.buffer_manager.send_buffer_not_empty():
                    if self.peer_window_size <= 0 or self.congestion_window_size <= 0:
                        break

                    segment_size = min(
                        self.buffer_manager.get_send_buffer_length(),
                        self.MAX_SEGMENT_SIZE,
                        self.peer_window_size,
                        self.congestion_window_size
                    )

                    segment = self.buffer_manager.pop_send_buffer(segment_size)

                    self._send_segment(bytes(segment))
                    self.peer_window_size -= segment_size
                    self.congestion_window_size -= segment_size
                self.send_event.clear()


    def _send_segment(self, data_segment: bytes):
        try:
            encrypted_payload = self.obfuscator.encrypt(data_segment)
        except Exception as e:
            logger.error(f"Encryption failed: {e}. Cannot send segment.")
            return

        packet = self.factory.data_packet(self.next_seq, self.next_ack, encrypted_payload)
        packet.receive_window = self.get_current_window_size()

        self.unacked_packets[self.next_seq] = (packet, time.time(), 0)

        self._send_packet(packet)

        self.next_seq += len(encrypted_payload)

    def _send_packet(self, packet: HtcpPacket):
        if not self.connection_termination_timer.is_active():
            self.connection_termination_timer.start()
        logger.debug(f"[*] Sending packet: {packet}")
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def _send_window_prober(self):
        pkt = self.factory.window_prober(self.next_seq, self.next_ack)
        logger.debug("Peer Recv Window is 0, sending window prober")
        self.unacked_packets[self.next_seq] = (pkt, time.time(), 0)
        self._send_packet(pkt)

    def send_all(self, data: bytes):
        if self.state != ConnectionState.CONNECTED:
            raise ConnectionErr("Sending Data on non connected pipe")

        with self._lock:
            self.buffer_manager.add_to_send_buffer(data)
            self.send_event.set()

    def send_syn_ack_packet(self, peer_syn_packet: HtcpPacket):
        self.sync_with_peer_by_syn(peer_syn_packet)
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
        
        packet.receive_window = self.get_current_window_size()
        self._send_packet(packet)
        logger.debug(f"[*] Sent ACK for data up to {self.next_ack}")

    def get_current_window_size(self) -> int:
        return self.initial_window_size - self.buffer_manager.get_receive_buffer_length()

    def _send_fin(self):
        pkt = self.factory.fin(self.next_seq, self.next_ack)
        self.next_seq += 1
        self._send_packet(pkt)

    def recv(self, size: int) -> bytes:
        self.receive_event.wait()
        if not self.active: return b''
        with self._lock:
            if self.buffer_manager.receive_buffer_not_empty():
                data = self.buffer_manager.pop_receive_buffer(size)
                if not self.buffer_manager.receive_buffer_not_empty():
                    self.receive_event.clear()
                return self.obfuscator.decrypt(bytes(data))
            else:
                if self.state not in [ConnectionState.CLOSE_WAIT, ConnectionState.LAST_ACK, ConnectionState.TIME_WAIT, ConnectionState.TERMINATED]:
                    self.receive_event.clear()
                return b''

    def _send_rst(self):
        packet = self.factory.rst(self.next_seq, self.next_ack)
        self._send_packet(packet)

    def force_close(self):
        self._send_rst()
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
            self._close_event.set()
            self.event_queue.put(ConnectionTerminated(self.dest))

    def close(self):
        with self._lock:
            if not self.connection_termination_timer.is_active():
                logger.debug(f"No packets for {self.CONNECTION_TIMEOUT} seconds, closing the connection")

            if self.state == ConnectionState.CONNECTED:
                logger.debug("Initiating active close...")
                self.state = ConnectionState.FIN_WAIT_1
                while self.buffer_manager.send_buffer_not_empty() or self.unacked_packets:
                    self._lock.release()
                    time.sleep(0.1)
                    self._lock.acquire()
                self._send_fin()
            elif self.state == ConnectionState.CLOSE_WAIT:
                logger.debug("Completing passive close, entering LAST_ACK.")
                self.state = ConnectionState.LAST_ACK
                while self.buffer_manager.send_buffer_not_empty() or self.unacked_packets:
                    self._lock.release()
                    time.sleep(0.1)
                    self._lock.acquire()
                self._send_fin()
            else:
                logger.warning(f"close() called in unhandled state: {self.state}")

        self._close_event.wait()