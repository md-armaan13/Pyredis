import threading
import traceback
from collections import deque


class ThreadPool:
    def __init__(self, num_threads: int = 2):
        assert num_threads > 0
        self.num_threads = num_threads
        self.task_queue = deque()
        self.cond = threading.Condition()
        self.threads: list[threading.Thread] = []
        self._create_threads()

    def _create_threads(self):
        for _ in range(self.num_threads):
            t = threading.Thread(target=self._worker, daemon=True)
            t.start()
            self.threads.append(t)

    def _worker(self):
        while True:
            with self.cond:
                while not self.task_queue:
                    self.cond.wait()
                fun, args = self.task_queue.popleft()
            try:
                fun(args)
            except Exception:
                traceback.print_exc()
            finally:
                del fun, args

    def submit(self, fun, args):
        with self.cond:
            self.task_queue.append((fun, args))
            self.cond.notify()