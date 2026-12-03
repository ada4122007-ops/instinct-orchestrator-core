"""TaskTransport: the only surface workers/producers use. A future remote
transport (HTTP/Broker) implements the same interface; core logic is unchanged."""
from abc import ABC, abstractmethod


class TaskTransport(ABC):
    @abstractmethod
    def enqueue(self, payload, idem_key=None, max_attempts=3): ...
    @abstractmethod
    def claim(self, worker, task_id=None): ...
    @abstractmethod
    def heartbeat(self, task_id, attempt_id, fence, worker=None): ...
    @abstractmethod
    def complete(self, task_id, attempt_id, fence, result=None, worker=None): ...
    @abstractmethod
    def fail(self, task_id, attempt_id, fence, error="", worker=None, retry=None): ...
    @abstractmethod
    def recover_expired(self): ...


class LocalTransport(TaskTransport):
    def __init__(self, core): self.core = core
    def enqueue(self, payload, idem_key=None, max_attempts=3):
        return self.core.enqueue(payload, idem_key, max_attempts)
    def claim(self, worker, task_id=None): return self.core.claim(worker, task_id)
    def heartbeat(self, task_id, attempt_id, fence, worker=None):
        return self.core.heartbeat(task_id, attempt_id, fence, worker)
    def complete(self, task_id, attempt_id, fence, result=None, worker=None):
        return self.core.complete(task_id, attempt_id, fence, result, worker)
    def fail(self, task_id, attempt_id, fence, error="", worker=None, retry=None):
        return self.core.fail(task_id, attempt_id, fence, error, worker, retry)
    def recover_expired(self): return self.core.recover_expired()
