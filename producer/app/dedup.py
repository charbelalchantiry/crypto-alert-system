"""Skip-unchanged logic: publish a coin only when CoinGecko reports a newer update."""


class LastPublishedTracker:
    """Remembers, per coin, the last_updated_at of the last successfully delivered message."""

    def __init__(self) -> None:
        self._last: dict[str, int] = {}

    def is_new(self, coin: str, last_updated_at: int) -> bool:
        previous = self._last.get(coin)
        return previous is None or last_updated_at > previous

    def mark_published(self, coin: str, last_updated_at: int) -> None:
        previous = self._last.get(coin)
        if previous is None or last_updated_at > previous:
            self._last[coin] = last_updated_at
