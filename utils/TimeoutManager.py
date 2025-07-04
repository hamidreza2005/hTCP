class TimeoutManager:
    timeout: float = 3.0
    estimated_rtt: float = 1.0
    dev_rtt: float = 0.5
    alpha = 0.125
    beta = 0.25

    def update_rtt(self, sample_rtt: float):
        self.dev_rtt = (1 - self.beta) * self.dev_rtt + self.beta * abs(self.estimated_rtt - sample_rtt)
        self.estimated_rtt = (1 - self.alpha) * self.estimated_rtt + self.alpha * sample_rtt
        self.timeout = self.estimated_rtt + 4 * self.dev_rtt

    def get_timeout(self) -> float:
        return self.timeout