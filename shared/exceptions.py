class BroCodeError(Exception):
    pass


class RiskBlockError(BroCodeError):
    pass


class CircuitBreakerError(BroCodeError):
    pass


class OrderError(BroCodeError):
    pass


class ExchangeError(BroCodeError):
    pass


class WarmupError(BroCodeError):
    pass
