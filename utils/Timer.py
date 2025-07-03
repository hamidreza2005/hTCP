import threading
import time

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
        """
        Internal wrapper function that gets executed by threading.Timer.
        It calls the user's function and then updates the running state.
        """
        try:
            # Only execute the function if the timer is still logically running
            # This helps prevent execution if cancel() was called just before it fired
            if self._is_running.is_set():
                self.function(*self.args, **self.kwargs)
        finally:
            # Ensure _is_running is cleared after the timer has fired
            # This is critical for knowing if the timer completed naturally
            with self._lock:
                self._is_running.clear()
                self._timer = None # Clear the reference to the finished timer

    def start(self):
        """
        Starts the timer. If the timer is already running, it will be cancelled
        and restarted with the same interval and function.
        """
        with self._lock:
            # If a timer is already active, cancel it first
            if self._timer and self._timer.is_alive():
                # print(f"[{time.strftime('%H:%M:%S')}] Timer already active. Cancelling existing timer...")
                self._timer.cancel()
                # It's good practice to join the old timer thread to ensure it cleans up
                # Use a timeout to prevent indefinite blocking if cancellation fails
                self._timer.join(timeout=self.interval + 1)
                # if self._timer.is_alive():
                #     print(f"[{time.strftime('%H:%M:%S')}] Warning: Old timer thread did not terminate gracefully.")
                self._timer = None # Ensure old reference is cleared

            # Create a brand new threading.Timer instance
            self._timer = threading.Timer(self.interval, self._run_task_wrapper)
            self._is_running.set() # Set the flag to indicate the timer is logically running
            self._timer.start()
            # print(f"[{time.strftime('%H:%M:%S')}] Timer started for {self.interval} seconds.")

    def cancel(self):
        """
        Cancels the timer if it is currently running.
        Returns True if the timer was cancelled, False otherwise (e.g., not running).
        """
        with self._lock:
            if self._timer and self._timer.is_alive():
                self._timer.cancel()
                self._is_running.clear() # Clear the flag
                # Join the thread to ensure it's fully stopped
                self._timer.join(timeout=self.interval + 1)
                # if self._timer.is_alive():
                #     print(f"[{time.strftime('%H:%M:%S')}] Warning: Timer did not terminate gracefully during cancel.")
                # else:
                #     print(f"[{time.strftime('%H:%M:%S')}] Timer cancelled and joined.")
                self._timer = None # Clear the reference
                return True
            else:
                # print(f"[{time.strftime('%H:%M:%S')}] No active timer to cancel or already finished.")
                self._timer = None # Ensure reference is cleared if it finished naturally
                self._is_running.clear() # Ensure flag is clear
                return False

    def reset(self):
        """
        Resets the timer. This is equivalent to cancelling the current timer
        (if active) and then starting a new one immediately.
        The countdown restarts from zero.
        """
        # print(f"[{time.strftime('%H:%M:%S')}] Resetting timer...")
        self.start() # Simply call start, which handles cancellation and new creation

    def is_active(self):
        """
        Checks if the timer is currently active (running its countdown).
        Returns True if active, False otherwise.
        """
        with self._lock:
            return self._timer is not None and self._timer.is_alive() and self._is_running.is_set()