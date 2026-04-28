class SeqCounter:
    """Sparkplug B sequence counter, wrapping at 255."""

    def __init__(self, initial: int = 0) -> None:
        if not 0 <= initial <= 255:
            raise ValueError("seq must be between 0 and 255")
        self._value = initial

    @property
    def value(self) -> int:
        return self._value

    def reset(self) -> None:
        self._value = 0

    def next(self) -> int:
        value = self._value
        self._value = (self._value + 1) % 256
        return value


class BdSeqCounter:
    """Sparkplug B birth/death sequence counter, wrapping at 255."""

    def __init__(self, initial: int = 0) -> None:
        if not 0 <= initial <= 255:
            raise ValueError("bdSeq must be between 0 and 255")
        self._value = initial

    @property
    def value(self) -> int:
        return self._value

    def advance(self) -> int:
        self._value = (self._value + 1) % 256
        return self._value
