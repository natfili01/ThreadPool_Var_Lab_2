import random
import time
import threading

from thread_pool import ThreadPool, Task


def producer(producer_id: int, pool: ThreadPool, tasks_count: int):
    for i in range(tasks_count):
        task_id = producer_id * 100 + i + 1
        duration = random.randint(5, 12)

        task = Task(
            task_id=task_id,
            producer_id=producer_id,
            duration=duration,
            created_at=time.time()
        )

        print(
            f"Producer {producer_id} created Task {task.task_id}. "
            f"Duration: {task.duration} sec."
        )

        pool.add_task(task)

        time.sleep(random.uniform(0.5, 1.5))


def main():
    pool = ThreadPool(worker_count=4, max_queue_duration=60)
    pool.start()

    producers = []

    producers_count = 3
    tasks_per_producer = 10

    for producer_id in range(1, producers_count + 1):
        producer_thread = threading.Thread(
            target=producer,
            args=(producer_id, pool, tasks_per_producer)
        )

        producer_thread.start()
        producers.append(producer_thread)

    time.sleep(3)
    pool.pause()

    time.sleep(5)
    pool.resume()

    for producer_thread in producers:
        producer_thread.join()

    print("All producers finished creating tasks.")

    #pool.shutdown()
    pool.shutdown_immediate()
    pool.print_metrics()


if __name__ == "__main__":
    main()