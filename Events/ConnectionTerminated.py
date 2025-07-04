from Events.Event import Event

class ConnectionTerminated(Event):
    def __init__(self, addr: tuple[str, int]):
        self.addr = addr