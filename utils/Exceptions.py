class UnavailableAction(Exception):
    pass

class ConnectionErr(Exception):
    pass

class ConnectionTimeout(Exception):
    def __init__(self, *args):
        message = "Connection Timed Out" if len(args) == 0 else args[0]
        super().__init__(message)

class ObfuscationErr(Exception):
    pass