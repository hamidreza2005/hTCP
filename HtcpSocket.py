import socket
import threading
import queue
from Events.Event import Event
from Events.ConnectionTerminated import ConnectionTerminated
from utils.Enums import ConnectionState
from utils.logger import logger
from HtcpConnection import HtcpConnection
from HtcpPacket import HtcpPacket
from connection.ConnectionTable import ConnectionTable
from collections import deque
from ConnectionFacade import ConnectionFacade
from utils import Exceptions

class HtcpSocket:
    BUFFER_SIZE = 4096

    u_socket: socket.socket
    src: tuple[str,int]
    dest: tuple[str,int]
    listen_mode: bool = False
    client_mode: bool = False
    active: bool = False
    queue_size: int
    accept_queue: deque[HtcpConnection]
    syn_queue: ConnectionTable
    connection_table: ConnectionTable

    def __init__(self):
        self.u_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.accept_queue = deque()
        self.syn_queue = ConnectionTable()
        self.connection_table = ConnectionTable()
        self.accept_event = threading.Event()
        self.event_queue = queue.Queue()

    def bind(self, addr: tuple[str, int]):
        self.src = addr
        self.u_socket.bind(self.src)

    def connect(self, dest: tuple[str,int], timeout: int = 10, obfuscation_code: int = 0):
        if self.listen_mode:
            raise Exceptions.UnavailableAction("[-] connect() cannot be called in listening mode")

        self.client_mode = True
        self.active = True
        self.dest = dest

        key = self._generate_connection_key(self.dest)

        conn = HtcpConnection(self.u_socket, self.dest, False, self.event_queue, obfuscation_code= obfuscation_code)
        conn.state = ConnectionState.CONNECTING
        self.connection_table[key] = conn

        conn.send_syn_packet()
        logger.info(f"[*] Sent SYN to {self.dest}")

        self.u_socket.settimeout(timeout)
        try:
            data, addr = self.u_socket.recvfrom(self.BUFFER_SIZE)
            packet = HtcpPacket.from_bytes(data)
            self._update_client_socket(conn, addr, key)

            if packet.SYN and packet.ACK:
                logger.info(f"[+] Received SYN-ACK from {addr}")

                if packet.ack_number != conn.next_seq:
                    logger.warning("SYN-ACK From Server contained wrong ack number, terminating the request")
                    conn.close()
                    self.connection_table.pop(key)
                    self.close()
                    return None

                ack_num = packet.seq_number + 1

                if conn.obfuscator.is_hybrid():
                    encrypted_aes_key = conn.obfuscator.process_server_public_key(packet.payload)
                    conn.send_ack(ack_num=packet.seq_number + 1, shadow_payload=encrypted_aes_key)
                else:
                    conn.send_ack(ack_num=packet.seq_number + 1)

                conn.state = ConnectionState.CONNECTED
                conn.next_ack = ack_num
                conn.peer_window_size = packet.receive_window
                logger.info(f"[*] Connection established with {addr}")
                self.u_socket.settimeout(None)

                self._start_listener()
            else:
                raise Exceptions.ConnectionErr("Handshake failed: Expected SYN-ACK")
        except socket.timeout:
            raise Exceptions.ConnectionTimeout("Connection timed out: No SYN-ACK received")

    def _update_client_socket(self, conn: HtcpConnection, addr: tuple[str,int], old_key):
        conn.set_src(self.u_socket.getsockname())
        self.connection_table.pop(old_key)
        new_key = self._generate_connection_key(addr)
        self.connection_table[new_key] = conn

    def listen(self, queue_size: int = 100):
        self.listen_mode = True
        self.active = True
        self.queue_size = queue_size
        self._start_listener()
        self._start_event_processor()
        logger.info(f"[+] Server Starting On Port {self.src[1]}")

    def _start_listener(self):
        threading.Thread(target=self._listener, daemon=True).start()

    def _listener(self):
        while self.active:
            try:
                data, addr = self.u_socket.recvfrom(self.BUFFER_SIZE)
                if not data:
                    continue

                key = self._generate_connection_key(addr)
                packet = HtcpPacket.from_bytes(data)
                conn = self.connection_table.get(key)

                if conn:
                    conn.handle_packet(packet)
                    continue

                if not self.listen_mode:
                    logger.warning("[-] handling this packet is not possible in client mode")
                    continue

                self._handle_three_way_handshake(packet, key, addr)
            except (socket.error, OSError):
                logger.error("[-] Listener thread shutting down. Lost Connection To Peer")
                break

    def _handle_three_way_handshake(self, packet: HtcpPacket, key,  addr: tuple[str,int]):
        if packet.SYN and not packet.ACK:
            if len(self.syn_queue) + len(self.accept_queue) >= self.queue_size:
                logger.info(f"[!] Connection refused from {addr}. Queue is full.")
                return

            logger.debug(f"[*] Received SYN from {addr}, obfuscation = {packet.obfuscation_code}")
            temp_conn = HtcpConnection(self.u_socket, addr, True, self.event_queue, obfuscation_code= packet.obfuscation_code)
            self.syn_queue[key] = temp_conn

            logger.debug(f"[*] Sending Syn-Ack To {addr}")
            temp_conn.send_syn_ack_packet(packet)

        elif packet.ACK and not packet.SYN:
            logger.debug(f"[+] Received ACK After SYN-ACK From {addr}")

            if key in self.syn_queue:
                conn = self.syn_queue.pop(key)
            else:
                logger.warning(f"[+] Received ACK After SYN-ACK From {addr} with No Connection !")
                return

            if conn:
                logger.info(f"[+] Connection established with {addr}")
                if conn.obfuscator.is_hybrid():
                    conn.obfuscator.process_encrypted_aes_key(packet.payload)
                conn.state = ConnectionState.CONNECTED

                self.connection_table[key] = conn
                self.accept_queue.append(conn)
                self.accept_event.set()
            else:
                logger.warning(f"[!] Received stray ACK from {addr}")

    def _generate_connection_key(self, addr: tuple[str,int]) -> tuple[str,int,str,int]:
        if self.listen_mode:
            src_ip , src_port = addr
            dest_ip, dest_port = self.u_socket.getsockname()
        else:
            src_ip, src_port = self.u_socket.getsockname()
            dest_ip, dest_port = addr

        return src_ip, src_port, dest_ip, dest_port

    def accept(self) -> (HtcpConnection, tuple[str,int]):
        while self.active:
            self.accept_event.wait()
            if self.accept_queue:
                conn = self.accept_queue.popleft()
                self.accept_event.clear()
                return ConnectionFacade(conn), conn.dest
        return None, None

    def recv(self, buffer_size: int):
        if self.listen_mode:
            raise Exceptions.UnavailableAction("[-] can't call this method when you are in listening mode")
        conn = self.connection_table.values()[0]
        return conn.recv(buffer_size)


    def send_all(self, data: bytes):
        if self.listen_mode:
            raise Exceptions.UnavailableAction("[-] can't call this method when you are in listening mode")
        conn = self.connection_table.values()[0]
        return conn.send_all(data)

    def close(self):
        for conn in self.connection_table.values():
            conn.close()
        self.active = False
        self.u_socket.close()

    def _start_event_processor(self):
        threading.Thread(target=self._event_processor_loop, daemon=True).start()

    def _event_processor_loop(self):
        while self.active:
            try:
                event = self.event_queue.get(timeout=1.0)
                logger.error('found something in queue')
                if not isinstance(event,Event):
                    raise Exception("items of event queue must be instance of Event object!")

                if isinstance(event, ConnectionTerminated):
                    connection_key = self._generate_connection_key(event.addr)
                    logger.info(f"Event Processor: Received termination event for {connection_key}")
                    if self.connection_table.get(connection_key):
                        self.connection_table.pop(connection_key)
                        logger.info(f"Connection {connection_key} successfully removed from connection table.")

                # self.event_queue.task_done()
            except queue.Empty:
                # logger.error("queue is empty")
                continue