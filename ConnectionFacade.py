from HtcpConnection import HtcpConnection

class ConnectionFacade:
    _connection: HtcpConnection

    def __init__(self, conn: HtcpConnection):
        self._connection = conn

    def is_terminated(self) -> bool:
        return self._connection.is_terminated()

    def send_all(self, data: bytes):
        return self._connection.send_all(data)

    def close(self):
        return self._connection.close()

    def force_close(self):
        return self._connection.force_close()

    def recv(self, size: int) -> bytes:
        return self._connection.recv(size)