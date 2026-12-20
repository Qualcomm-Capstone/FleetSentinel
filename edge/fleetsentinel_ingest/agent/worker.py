from abc import ABC, abstractmethod
from threading import Event, Thread


class BackgroundWorker(ABC):
    def __init__(self, name: str, timeout: float):
        self.name = name
        self.timeout = timeout
        self.stop_event = Event()
        self._thread = Thread(name=name, target=self._work, daemon=True)

    @abstractmethod
    def _work(self) -> None:
        """중지 요청이나 복구할 수 없는 오류가 있을 때만 종료한다."""

    @property
    def alive(self):
        return self._thread.is_alive()

    def start(self):
        self._thread.start()

    def wait(self, timeout=None):
        if self._thread.ident is not None:
            self._thread.join(timeout)

    def close(self):
        self.stop_event.set()
        self.wait(self.timeout)
        if self.alive:
            raise TimeoutError(f"{self.name} did not stop within {self.timeout}s")
