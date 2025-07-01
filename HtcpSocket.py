import socket
import Exceptions
import threading
import collections
import time
from Enums import ConnectionState
from logger import logger
from HtcpConnection import HtcpConnection
from HtcpPacket import HtcpPacket

class HtcpSocket:
    BUFFER_SIZE = 4096

    u_socket: socket.socket
    src: tuple[str,int]
    dest: tuple[str,int]
    listen_mode: bool = False
    client_mode: bool = False
    active: bool = False
    queue_size: int
    accept_queue: collections.deque[HtcpConnection]
    accept_queue_lock = threading.Lock()
    syn_queue: dict[tuple[str, int, str, int], HtcpConnection]
    syn_queue_lock = threading.Lock()
    connection_table: dict[tuple[str, int, str, int], HtcpConnection]
    connection_table_lock = threading.Lock()

    def __init__(self):
        self.u_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.accept_queue = collections.deque()
        self.syn_queue = {}
        self.connection_table = {}

    def bind(self, ip: str, port: int):
        self.src = (ip,port)
        self.u_socket.bind(self.src)

    def connect(self, ip: str, port:int, timeout: int = 10):
        if self.listen_mode:
            raise Exceptions.UnavailableAction("[-] connect() cannot be called in listening mode")

        self.client_mode = True
        self.active = True
        self.dest = (ip, port)

        key = self._get_connection_key(self.dest)

        conn = HtcpConnection(self.u_socket, self.dest)
        conn.state = ConnectionState.CONNECTING
        self.connection_table[key] = conn

        conn.send_syn_packet()
        logger.info(f"[*] Sent SYN to {self.dest}")

        # 2. Wait for SYN-ACK
        # This is tricky. The client socket also needs to be able to receive packets.
        # A simple way is a blocking recvfrom with a timeout.
        self.u_socket.settimeout(timeout)
        try:
            data, addr = self.u_socket.recvfrom(self.BUFFER_SIZE)
            packet = HtcpPacket.from_bytes(data)

            if packet.SYN and packet.ACK:
                logger.info(f"[+] Received SYN-ACK from {addr}")
                # Sequence number validation should happen here

                conn.state = ConnectionState.CONNECTED

                conn.send_ack(packet.seq_number + 1)
                logger.info(f"[*] Connection established with {addr}")

                self._start_listener()

                return conn
            else:
                raise Exceptions.ConnectionErr("Handshake failed: Expected SYN-ACK")
        except socket.timeout:
            raise Exceptions.ConnectionTimeout("Connection timed out: No SYN-ACK received")
        finally:
            self.u_socket.settimeout(None)

    def listen(self, queue_size: int = 100):
        self.listen_mode = True
        self.active = True
        self.queue_size = queue_size
        self._start_listener()
        logger.info(f"[+] Server Starting On Port {self.src[1]}")

    def _start_listener(self):
        threading.Thread(target=self._listener, daemon=True).start()

    def _listener(self):
        while self.active:
            try:
                data, addr = self.u_socket.recvfrom(self.BUFFER_SIZE)
                if not data:
                    continue

                key = self._get_connection_key(addr)
                packet = HtcpPacket.from_bytes(data)

                with self.connection_table_lock:
                    conn = self.connection_table.get(key)

                if conn:

                    conn.handle_packet(packet)
                    continue

                if not self.listen_mode:
                    logger.warning("[-] handling this packet is not possible in client mode")
                    continue

                if packet.SYN and not packet.ACK:
                    with self.syn_queue_lock, self.accept_queue_lock:
                        if len(self.syn_queue) + len(self.accept_queue) >= self.queue_size:
                            logger.info(f"[!] Connection refused from {addr}. Queue is full.")
                            continue

                    logger.debug(f"[*] Received SYN from {addr}")
                    temp_conn = HtcpConnection(self.u_socket, addr)
                    with self.syn_queue_lock:
                        self.syn_queue[key] = temp_conn

                    logger.debug(f"[*] Sending Syn-Ack To {addr}")
                    temp_conn.send_syn_ack_packet()

                elif packet.ACK and not packet.SYN:
                    logger.debug(f"[+] Received ACK After SYN-ACK From {addr}")
                    with self.syn_queue_lock:
                        if key in self.syn_queue:
                            conn = self.syn_queue.pop(key)

                    if conn:
                        logger.info(f"[+] Connection established with {addr}")
                        conn.state = ConnectionState.CONNECTED

                        with self.connection_table_lock:
                            self.connection_table[key] = conn
                        with self.accept_queue_lock:
                            self.accept_queue.append(conn)
                    else:
                        logger.warning(f"[!] Received stray ACK from {addr}")

            except (socket.error, OSError):
                logger.error("[-] Listener thread shutting down.")
                break

    def _get_connection_key(self, addr: tuple[str,int]) -> tuple[str,int,str,int]:
        if self.listen_mode:
            src_ip , src_port = addr
            dest_ip, dest_port = self.u_socket.getsockname()
        else:
            src_ip, src_port = self.u_socket.getsockname()
            dest_ip, dest_port = addr

        return src_ip, src_port, dest_ip, dest_port

    def accept(self) -> (HtcpConnection, tuple[str,int]):
        while self.active:
            with self.accept_queue_lock:
                if self.accept_queue:
                    conn = self.accept_queue.popleft()
                    return conn, conn.dest
            time.sleep(0.05)
        return None, None

    def receive(self):
        if self.listen_mode:
            raise Exceptions.UnavailableAction("[-] can't call this method when you are in listening mode")
        pass

    def close(self):
        self.active = False
        with self.connection_table_lock:
            for conn in self.connection_table.values():
                conn.close()
        self.u_socket.close()