import threading
import time
import random
from dataclasses import dataclass
from collections import deque
from typing import Optional


@dataclass
class Task:
    task_id: int
    producer_id: int
    duration: int
    created_at: float
    started_at: Optional[float] = None
    finished_at: Optional[float] = None


class ThreadPool:
    def __init__(self, worker_count: int = 4, max_queue_duration: int = 60):
        self.worker_count = worker_count
        self.max_queue_duration = max_queue_duration

        self.queue = deque()
        self.total_queue_duration = 0

        self.lock = threading.Lock()
        self.condition = threading.Condition(self.lock)

        self.workers = []
        self.is_shutdown = False
        self.is_paused = False

        self.created_tasks = 0
        self.accepted_tasks = 0
        self.rejected_tasks = 0
        self.completed_tasks = 0

    def start(self):
        for worker_id in range(1, self.worker_count + 1):
            worker = threading.Thread(
                target=self.worker_loop,
                args=(worker_id,)
            )
            worker.start()
            self.workers.append(worker)

        print(f"ThreadPool started with {self.worker_count} workers.")

    def worker_loop(self, worker_id: int):
        print(f"Worker {worker_id} started.")

        while True:
            with self.condition:
                while not self.queue and not self.is_shutdown:
                    self.condition.wait()

                if self.is_shutdown and not self.queue:
                    print(f"Worker {worker_id} stopped.")
                    break

                task = self.queue.popleft()
                self.total_queue_duration -= task.duration

            task.started_at = time.time()

            print(
                f"Worker {worker_id} started Task {task.task_id} "
                f"from Producer {task.producer_id}. "
                f"Duration: {task.duration} sec."
            )

            time.sleep(task.duration)

            task.finished_at = time.time()

            with self.lock:
                self.completed_tasks += 1

            print(f"Worker {worker_id} finished Task {task.task_id}.")