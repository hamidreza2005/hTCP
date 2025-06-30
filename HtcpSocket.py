import socket
import Exceptions
import threading
import collections
from Enums import ConnectionState
from logger import logger
from HtcpConnection import HtcpConnection
from HtcpPacket import HtcpPacket

class HtcpSocket:
    BUFFER_SIZE = 4096

    u_socket: socket.socket
    ip: str
    port: int
    listen_mode: bool
    client_mode: bool
    active: bool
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
        self.active = False

    def bind(self,ip: str, port: int):
        self.ip = ip
        self.port = port
        self.u_socket.bind((ip,port))

    def connect(self, timeout: int = 10):
        self.client_mode = True
        pass

    def listen(self, queue_size: int = 100):
        self.listen_mode = True
        self.active = True
        self.queue_size = queue_size
        threading.Thread(target=self._listener, daemon=True).start()
        logger.info(f"[+] Server Starting On Port {self.port}")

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

                    temp_conn.send_syn_ack_packet()

                elif packet.ACK and not packet.SYN:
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
        client_ip , client_port = addr
        server_ip, server_port = self.u_socket.getsockname()
        return server_ip, server_port, client_ip, client_port

    def accept(self):
        pass

    def receive(self):
        if self.listen_mode:
            raise Exceptions.UnavailableAction("[-] can't call this method when you are in listening mode")
        pass