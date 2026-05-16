import threading
import time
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

        self.total_execution_time = 0.0
        self.total_waiting_time = 0.0
        self.max_queue_duration_reached = 0
        self.queue_length_samples = []

    def start(self):
        for worker_id in range(1, self.worker_count + 1):
            worker = threading.Thread(
                target=self.worker_loop,
                args=(worker_id,)
            )
            worker.start()
            self.workers.append(worker)

        print(f"ThreadPool started with {self.worker_count} workers.")

    def add_task(self, task: Task) -> bool:
        with self.condition:
            self.created_tasks += 1

            if self.is_shutdown:
                self.rejected_tasks += 1
                print(
                    f"Task {task.task_id} rejected because ThreadPool is shutting down."
                )
                return False

            projected_queue_duration = self.total_queue_duration + task.duration

            if projected_queue_duration > self.max_queue_duration:
                self.rejected_tasks += 1

                print(
                    f"Task {task.task_id} from Producer {task.producer_id} rejected. "
                    f"Task duration: {task.duration} sec. "
                    f"Queue duration would be: {projected_queue_duration} sec."
                )

                return False

            self.queue.append(task)
            self.total_queue_duration += task.duration
            self.accepted_tasks += 1

            self.max_queue_duration_reached = max(
                self.max_queue_duration_reached,
                self.total_queue_duration
            )

            self.queue_length_samples.append(len(self.queue))

            print(
                f"Task {task.task_id} from Producer {task.producer_id} added. "
                f"Task duration: {task.duration} sec. "
                f"Current queue duration: {self.total_queue_duration} sec. "
                f"Queue length: {len(self.queue)}."
            )

            self.condition.notify()
            return True

    def worker_loop(self, worker_id: int):
        print(f"Worker {worker_id} started.")

        while True:
            with self.condition:
                while (not self.queue or self.is_paused) and not self.is_shutdown:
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

            execution_time = task.finished_at - task.started_at
            waiting_time = task.started_at - task.created_at

            with self.lock:
                self.completed_tasks += 1
                self.total_execution_time += execution_time
                self.total_waiting_time += waiting_time

            print(f"Worker {worker_id} finished Task {task.task_id}.")

    def pause(self):
        with self.condition:
            self.is_paused = True
            print("ThreadPool paused.")

    def resume(self):
        with self.condition:
            self.is_paused = False
            self.condition.notify_all()
            print("ThreadPool resumed.")

    def shutdown(self):
        print("Shutdown requested.")

        with self.condition:
            self.is_shutdown = True
            self.condition.notify_all()

        for worker in self.workers:
            worker.join()

        print("ThreadPool stopped.")

    def shutdown_immediate(self):
        print("Immediate shutdown requested.")

        with self.condition:
            discarded_tasks = len(self.queue)
            discarded_duration = self.total_queue_duration

            self.queue.clear()
            self.total_queue_duration = 0
            self.is_shutdown = True

            self.condition.notify_all()

        for worker in self.workers:
            worker.join()

        print(
            f"ThreadPool stopped immediately. "
            f"Discarded tasks: {discarded_tasks}. "
            f"Discarded queue duration: {discarded_duration} sec."
        )

    def print_metrics(self, filename: str = "metrics_report.txt"):
        lines = []

        lines.append("========== METRICS ==========")
        lines.append(f"Worker count: {self.worker_count}")
        lines.append(f"Created tasks: {self.created_tasks}")
        lines.append(f"Accepted tasks: {self.accepted_tasks}")
        lines.append(f"Rejected tasks: {self.rejected_tasks}")
        lines.append(f"Completed tasks: {self.completed_tasks}")

        if self.completed_tasks > 0:
            average_execution_time = self.total_execution_time / self.completed_tasks
            average_waiting_time = self.total_waiting_time / self.completed_tasks
        else:
            average_execution_time = 0
            average_waiting_time = 0

        if self.queue_length_samples:
            average_queue_length = sum(self.queue_length_samples) / len(self.queue_length_samples)
        else:
            average_queue_length = 0

        lines.append(f"Average task execution time: {average_execution_time:.2f} sec")
        lines.append(f"Average waiting time in queue: {average_waiting_time:.2f} sec")
        lines.append(f"Average queue length: {average_queue_length:.2f}")
        lines.append(f"Max queue duration reached: {self.max_queue_duration_reached} sec")
        lines.append("=============================")

        metrics_text = "\n".join(lines)

        print("\n" + metrics_text + "\n")

        with open(filename, "w", encoding="utf-8") as file:
            file.write(metrics_text)

        print(f"Metrics saved to file: {filename}")