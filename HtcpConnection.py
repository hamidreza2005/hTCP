from HtcpPacket import HtcpPacket
from PacketFactory import PacketFactory
from Enums import ConnectionState
from logger import  logger
from Exceptions import *
import socket
import random
import threading
import time

class HtcpConnection:
    RETRANSMISSION_TIMEOUT = 3.0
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


        # --- Core State Attributes ---
        # Use a random sequence number to start to prevent sequence prediction attacks.
        self.next_seq: int = random.randint(0,100000)
        # This will be set by the peer's initial SYN packet's sequence number.
        self.next_ack: int = 0

        # --- Buffers ---
        # Data received in order, ready for the user application to .receive()
        self.receive_buffer = bytearray()
        self.send_buffer = bytearray()
        # Packets received out of order, waiting for missing pieces to arrive.
        self.out_of_order_buffer: dict[int, HtcpPacket] = {}

        # --- Reliability & Retransmission ---
        # A thread-safe dictionary to store packets we've sent but haven't been ACKed.
        self.unacked_packets: dict[int, tuple[HtcpPacket, float]] = {}

        # --- Threading & Synchronization ---
        self.lock = threading.Lock()
        self.receive_event = threading.Event()  # Signals when data is available for .receive()
        self.active = is_active

        self.retransmission_thread = threading.Thread(target=self._retransmission_worker, daemon=True)
        if self.active:
            self.retransmission_thread.start()

    def set_initial_ack_number(self, ack_num: int):
        with self.lock:
            self.next_ack = ack_num + 1

    def send(self, data: bytes):
        """
        Public method to send data. It segments the data and calls an internal
        method to send each packet.
        """
        # Split data into segments that fit into our max payload size.
        for i in range(0, len(data), self.MAX_PAYLOAD_SIZE):
            segment = data[i:i + self.MAX_PAYLOAD_SIZE]
            with self.lock:
                self._send_segment(segment)

    def _send_segment(self, data_segment: bytes):
        """
        Internal method to create, store, and send a single packet.
        This method MUST be called within a `with self.lock:` block.
        """
        # Create the packet with the current sequence number.
        packet = self.factory.data_packet(self.next_seq, self.next_ack, data_segment)
        packet.ack_number = self.next_ack

        print(f"[*] Sending packet: {packet}")

        # Store for retransmission before sending.
        self.unacked_packets[self.next_seq] = (packet, time.time())

        self.u_socket.sendto(packet.to_bytes(), self.dest)

        # Increment the sequence number by the length of the payload.
        self.next_seq += len(data_segment)

    def _handle_packet(self, packet: HtcpPacket):
        """
        The "brain" of the connection. Processes every incoming packet.
        This method is called by the main socket's listener thread.
        """
        print("Received This Packet, Don't know what to do with it:")
        print(packet)
        with self.lock:
            # --- Part A: Process the Acknowledgment ---
            if packet.ACK:
                # The ack_number confirms all data *before* it was received.
                # We can remove any packets with a sequence number less than the incoming ack_number.
                acked_seq_nums = [seq for seq in self.unacked_packets if seq < packet.ack_number]

                if acked_seq_nums:
                    logger.debug(
                        f"[+] Received ACK for seq up to {packet.ack_number}. Clearing {len(acked_seq_nums)} packets."
                    )
                    for seq in acked_seq_nums:
                        del self.unacked_packets[seq]

            # --- Part B: Process the Payload (if it exists) ---
            if packet.payload:
                # 1. Is it the exact packet we were expecting?
                if packet.seq_number == self.next_ack:
                    print(f"[+] Received correct in-order packet with Seq={packet.seq_number}")
                    self.receive_buffer.extend(packet.payload)
                    self.next_ack += len(packet.payload)

                    # Check if this packet fills a gap and allows us to use stored out-of-order packets.
                    while self.next_ack in self.out_of_order_buffer:
                        next_packet = self.out_of_order_buffer.pop(self.next_ack)
                        print(f"[+] Pulled packet Seq={next_packet.seq_number} from out-of-order buffer.")
                        self.receive_buffer.extend(next_packet.payload)
                        self.next_ack += len(next_packet.payload)

                    # Signal the user application that data is ready.
                    self.receive_event.set()

                # 2. Is it a future packet we should save?
                elif packet.seq_number > self.next_ack:
                    print(f"[!] Received out-of-order packet Seq={packet.seq_number}. Storing it.")
                    if packet.seq_number not in self.out_of_order_buffer:
                        self.out_of_order_buffer[packet.seq_number] = packet

                # 3. Is it an old, duplicate packet?
                else:  # packet.seq_number < self.next_ack
                    print(f"[!] Received old duplicate packet Seq={packet.seq_number}. Discarding.")

                # --- Part C: Send an Acknowledgment for the data received ---
                # Always send an ACK to let the sender know what you've received.
                ack_packet = self.factory.ack(self.next_seq, self.next_ack)
                self.u_socket.sendto(ack_packet.to_bytes(), self.dest)
                logger.debug(f"[*] Sent ACK for data up to {self.next_ack}")

    def _retransmission_worker(self):
        """
        A background thread that periodically checks for unacknowledged packets
        and retransmits them if their timer has expired.
        """
        while self.active:
            time.sleep(0.1)

            with self.lock:
                if not self.unacked_packets:
                    continue

                current_time = time.time()
                for seq, (packet, time_sent) in list(self.unacked_packets.items()):
                    if current_time - time_sent > self.RETRANSMISSION_TIMEOUT:
                        logger.debug(f"[!] Timeout! Retransmitting packet with Seq={seq}")
                        self.u_socket.sendto(packet.to_bytes(), self.dest)
                        self.unacked_packets[seq] = (packet, current_time)

    def close(self):
        """Gracefully closes the connection."""
        print("Closing connection...")
        # Wait for all data to be sent and acknowledged.
        while True:
            with self.lock:
                if not self.unacked_packets and not self.send_buffer:  # Assuming you add a send_buffer
                    break
            time.sleep(0.1)

        # Implement FIN handshake here.
        self.active = False
        self.receive_event.set()  # Wake up any waiting receive() calls.
        print("Connection closed.")

    def set_src(self, src: tuple[str,int]):
        self.src = src
        self.factory.src_port = src[1]

    def send_all(self, payload: bytes):
        if self.state != ConnectionState.CONNECTED:
            raise ConnectionErr("Sending Data on non connected pipe")

        self.send(payload)

    def send_syn_ack_packet(self, peer_seq_num: int):
        self.next_seq += 1
        self.set_initial_ack_number(peer_seq_num)
        packet = self.factory.syn_ack(self.next_ack)
        packet.seq_number = self.next_seq
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def send_syn_packet(self):
        packet = self.factory.syn()
        packet.seq_number = self.next_seq
        self.next_seq += 1
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def send_ack(self, ack_num: int):
        packet = self.factory.ack(self.next_seq, ack_num)
        self.next_ack = ack_num
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def recv(self, size: int) -> bytes:
        while True:
            time.sleep(0.05)
            with self.lock:
                if not self.receive_buffer:
                    continue
                data = self.receive_buffer[0:size]
                del self.receive_buffer[0:size]
                return data

    def force_close(self):
        packet = self.factory.rst()
        self.u_socket.sendto(packet.to_bytes(), self.dest)

    def is_terminated(self) -> bool:
        return self.state == ConnectionState.TERMINATED