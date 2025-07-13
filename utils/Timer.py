import threading

class Timer:
    def __init__(self, interval, function, *args, **kwargs):
        self.interval = interval
        self.function = function
        self.args = args
        self.kwargs = kwargs
        self._timer = None
        self._lock = threading.Lock()
        self._is_running = threading.Event()

    def _run_task_wrapper(self):
        try:
            if self._is_running.is_set():
                self.function(*self.args, **self.kwargs)
        finally:
            with self._lock:
                self._is_running.clear()
                self._timer = None

    def start(self):
        with self._lock:
            if self._timer and self._timer.is_alive():
                self._timer.cancel()
                self._timer.join(timeout=self.interval + 1)
                self._timer = None

            self._timer = threading.Timer(self.interval, self._run_task_wrapper)
            self._is_running.set()
            self._timer.start()

    def cancel(self) -> bool:
        with self._lock:
            if self._timer and self._timer.is_alive():
                self._timer.cancel()
                self._is_running.clear()
                self._timer.join(timeout=self.interval + 1)
                self._timer = None
                return True
            else:
                self._timer = None
                self._is_running.clear()
                return False

    def reset(self):
        self.start()

    def set_interval(self, interval: float):
        self.interval = interval

    def is_active(self):
        with self._lock:
            return self._timer is not None and self._timer.is_alive() and self._is_running.is_set()