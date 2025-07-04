from enum import Enum

class ConnectionState(Enum):
    INIT = 1
    CONNECTED = 2
    CONNECTING = 3
    TERMINATED = 4
    FIN_WAIT_1 = 5
    FIN_WAIT_2 = 6
    CLOSE_WAIT = 7
    LAST_ACK = 8
    TIME_WAIT = 9
    HANDSHAKING = 10
