import threading
from HtcpConnection import HtcpConnection

class ConnectionTable:
    _lock = threading.Lock()
    _table: dict[tuple[str, int, str, int], HtcpConnection]

    def __init__(self):
        self._table = {}

    def __setitem__(self, key, value):
        with self._lock:  # Acquire the lock before writing
            self._table[key] = value

    def __getitem__(self, key):
        with self._lock:  # Acquire the lock before reading
            return self._table[key]

    def __delitem__(self, key):
        with self._lock:
            del self._table[key]

    def get(self, key, default=None):
        with self._lock:
            return self._table.get(key, default)

    def pop(self, key, default=None):
        with self._lock:
            return self._table.pop(key, default)

    def __contains__(self, key):
        with self._lock:
            return key in self._table

    def __len__(self):
        with self._lock:
            return len(self._table)

    def keys(self):
        with self._lock:
            return list(self._table.keys())  # Return a list, not a view

    def values(self):
        with self._lock:
            return list(self._table.values())  # Return a list, not a view