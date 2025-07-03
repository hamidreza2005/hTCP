from enum import Enum


class ConnectionState(Enum):
    CONNECTED = 1
    CONNECTING = 2
    TERMINATED = 3
    TERMINATING = 4
    INIT = 5
