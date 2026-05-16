# Lab 2: Custom Thread Pool Synchronization

## English Version

### Project Description

This project implements a custom thread pool in Python for Laboratory Work №2: Basic Synchronization Primitives.

The program demonstrates how multiple producer threads create tasks, while a fixed number of worker threads execute accepted tasks from a shared queue. Synchronization is implemented using `threading.Lock` and `threading.Condition`.

The project is based on Variant 13.

### Variant 13

According to Variant 13, the thread pool must have the following characteristics:

- 4 worker threads;
- 1 task queue;
- tasks are added to the end of the queue;
- a task is taken from the queue immediately when a worker thread is available;
- each task takes a random execution time from 5 to 12 seconds;
- a task is rejected if the total expected execution time of all tasks currently in the queue plus the new task duration is greater than 60 seconds.

### Implemented Functionality

The project implements:

- custom `ThreadPool` class;
- custom `Task` data structure;
- multiple producer threads;
- fixed number of worker threads;
- shared task queue;
- thread-safe task submission;
- task rejection logic for Variant 13;
- synchronization using `Lock` and `Condition`;
- pause and resume support;
- graceful shutdown;
- immediate shutdown;
- execution metrics;
- saving metrics to `metrics_report.txt`.

### Project Structure

```text
Lab_2/
│
├── main.py
├── thread_pool.py
├── metrics_report.txt
├── README.md
└── .gitignore
```

### File Description

#### `thread_pool.py`

This file contains the main implementation of the custom thread pool.

Main components:

- `Task` — a data class that stores task information;
- `ThreadPool` — a class that manages workers, the task queue, synchronization, shutdown, and metrics.

The `ThreadPool` class includes the following methods:

- `start()` — starts worker threads;
- `add_task()` — adds a task to the queue or rejects it;
- `worker_loop()` — defines the behavior of worker threads;
- `pause()` — temporarily pauses task execution;
- `resume()` — resumes task execution;
- `shutdown_graceful()` — stops the pool after all accepted tasks are completed;
- `shutdown_immediate()` — clears the queue and stops the pool as soon as possible;
- `print_metrics()` — prints and saves execution metrics.

#### `main.py`

This file contains the main test scenario.

The program:

1. Creates a `ThreadPool` with 4 worker threads.
2. Starts 3 producer threads.
3. Each producer creates 10 tasks.
4. Each task receives a random duration from 5 to 12 seconds.
5. The thread pool accepts or rejects tasks according to the Variant 13 rule.
6. The program tests pause and resume functionality.
7. The program shuts down the pool.
8. Metrics are printed and saved to a file.

#### `metrics_report.txt`

This file stores the final execution metrics after running the program.

Example metrics:

```text
========== METRICS ==========
Worker count: 4
Created tasks: 30
Accepted tasks: 13
Rejected tasks: 17
Completed tasks: 13
Average task execution time: 8.93 sec
Average waiting time in queue: 8.06 sec
Average queue length: 3.38
Max queue duration reached: 58 sec
=============================
```

### How to Run

Open the project folder in VS Code.

Run the program from the terminal:

```bash
python main.py
```

If `python` does not work, use:

```bash
py main.py
```

### Expected Output

The console output shows:

- worker thread creation;
- producer task creation;
- accepted tasks;
- rejected tasks;
- pause and resume events;
- worker task execution;
- shutdown process;
- final metrics.

Example output fragment:

```text
Worker 1 started.
Worker 2 started.
Worker 3 started.
Worker 4 started.
ThreadPool started with 4 workers.

Producer 1 created Task 101. Duration: 10 sec.
Task 101 from Producer 1 added. Task duration: 10 sec.

Task 105 from Producer 1 rejected. Task duration: 5 sec. Queue duration would be: 62 sec.

ThreadPool paused.
ThreadPool resumed.

========== METRICS ==========
Worker count: 4
Created tasks: 30
Accepted tasks: 13
Rejected tasks: 17
Completed tasks: 13
=============================
```

### Synchronization Explanation

The program uses two main synchronization primitives.

#### Lock

`threading.Lock` is used to protect shared data from simultaneous access by multiple threads.

Protected data includes:

- task queue;
- task counters;
- queue duration;
- execution metrics.

#### Condition Variable

`threading.Condition` is used to allow worker threads to wait until a new task appears in the queue.

Instead of constantly checking the queue, a worker thread waits while the queue is empty. When a producer adds a new task, it calls `notify()` and wakes one worker thread.

This makes the thread pool more efficient and correctly synchronized.

### Task Rejection Logic

The main rule of Variant 13 is implemented in the `add_task()` method.

Before adding a new task, the program calculates:

```text
projected_queue_duration = current_queue_duration + new_task_duration
```

If this value is greater than 60 seconds, the task is rejected:

```text
projected_queue_duration > 60
```

Rejected tasks are not added to the queue and are not executed by worker threads. They are counted separately in the final metrics.

### Shutdown Modes

The project supports two shutdown modes.

#### Graceful Shutdown

`shutdown_graceful()` stops accepting new tasks but allows all accepted tasks in the queue to finish.

This mode is used for the main final test run.

#### Immediate Shutdown

`shutdown_immediate()` clears the task queue and stops the pool as soon as possible.

Tasks that are still waiting in the queue are discarded. Tasks already being executed by worker threads are allowed to finish because Python threads cannot be safely killed externally.

### Metrics

The program calculates the following metrics:

- number of worker threads;
- number of created tasks;
- number of accepted tasks;
- number of rejected tasks;
- number of completed tasks;
- average task execution time;
- average waiting time in queue;
- average queue length;
- maximum queue duration reached.

Metrics are displayed in the console and saved to:

```text
metrics_report.txt
```

### Technologies Used

- Python 3.9
- `threading`
- `time`
- `random`
- `dataclasses`
- `collections.deque`

### Conclusion

The implemented program demonstrates the basic principles of parallel programming and synchronization. The custom thread pool manages several worker threads, accepts tasks from multiple producers, protects shared resources using synchronization primitives, and applies the task rejection rule required by Variant 13.

The results show that the thread pool correctly accepts tasks while the queue duration limit is not exceeded and rejects tasks when the limit would become greater than 60 seconds. The program also supports pause, resume, graceful shutdown, immediate shutdown, and metric collection.

---

## Українська версія

### Опис проєкту

Цей проєкт реалізує власний пул потоків мовою Python для лабораторної роботи №2 “Дослідження базових примітивів синхронізації”.

Програма демонструє роботу декількох потоків-додавальників задач, які створюють задачі та передають їх у спільний пул потоків. Прийняті задачі виконуються фіксованою кількістю робочих потоків. Для синхронізації використано `threading.Lock` та `threading.Condition`.

Проєкт виконано відповідно до варіанта 13.

### Варіант 13

Згідно з варіантом 13, пул потоків має такі характеристики:

- 4 робочі потоки;
- 1 черга виконання;
- задачі додаються в кінець черги;
- задача береться на виконання одразу, якщо є вільний робочий потік;
- кожна задача займає випадковий час виконання від 5 до 12 секунд;
- задача відкидається, якщо сумарний час виконання всіх задач у черзі разом із новою задачею перевищує 60 секунд.

### Реалізований функціонал

У проєкті реалізовано:

- власний клас `ThreadPool`;
- власну структуру задачі `Task`;
- декілька producer-потоків;
- фіксовану кількість worker-потоків;
- спільну чергу задач;
- потокобезпечне додавання задач;
- логіку відкидання задач відповідно до варіанта 13;
- синхронізацію за допомогою `Lock` та `Condition`;
- тимчасову зупинку роботи пулу;
- відновлення роботи пулу;
- коректне завершення роботи;
- моментальне завершення роботи;
- збір метрик виконання;
- збереження метрик у файл `metrics_report.txt`.

### Структура проєкту

```text
Lab_2/
│
├── main.py
├── thread_pool.py
├── metrics_report.txt
├── README.md
└── .gitignore
```

### Опис файлів

#### `thread_pool.py`

Файл містить основну реалізацію власного пулу потоків.

Основні компоненти:

- `Task` — клас даних, який зберігає інформацію про задачу;
- `ThreadPool` — клас, який керує робочими потоками, чергою задач, синхронізацією, завершенням роботи та метриками.

Клас `ThreadPool` містить такі основні методи:

- `start()` — запускає робочі потоки;
- `add_task()` — додає задачу в чергу або відкидає її;
- `worker_loop()` — описує поведінку робочого потоку;
- `pause()` — тимчасово зупиняє взяття нових задач із черги;
- `resume()` — відновлює роботу пулу;
- `shutdown_graceful()` — завершує роботу після виконання всіх прийнятих задач;
- `shutdown_immediate()` — очищує чергу та завершує роботу якнайшвидше;
- `print_metrics()` — виводить і зберігає метрики виконання.

#### `main.py`

Файл містить основний сценарій тестування програми.

Програма виконує такі дії:

1. Створює пул потоків із 4 робочими потоками.
2. Запускає 3 producer-потоки.
3. Кожен producer створює по 10 задач.
4. Кожна задача отримує випадковий час виконання від 5 до 12 секунд.
5. Пул потоків приймає або відкидає задачі відповідно до правила варіанта 13.
6. Перевіряється робота `pause()` та `resume()`.
7. Пул потоків завершує роботу.
8. Метрики виводяться в консоль і зберігаються у файл.

#### `metrics_report.txt`

Файл містить фінальні метрики після запуску програми.

Приклад метрик:

```text
========== METRICS ==========
Worker count: 4
Created tasks: 30
Accepted tasks: 13
Rejected tasks: 17
Completed tasks: 13
Average task execution time: 8.93 sec
Average waiting time in queue: 8.06 sec
Average queue length: 3.38
Max queue duration reached: 58 sec
=============================
```

### Як запустити програму

Відкрити папку проєкту у VS Code.

Запустити програму з терміналу:

```bash
python main.py
```

Якщо команда `python` не працює, можна використати:

```bash
py main.py
```

### Очікуваний результат

У консолі відображаються:

- запуск робочих потоків;
- створення задач producer-потоками;
- додавання задач у чергу;
- відкидання задач;
- події pause/resume;
- початок і завершення виконання задач worker-потоками;
- процес завершення роботи пулу;
- фінальні метрики.

Приклад фрагмента виводу:

```text
Worker 1 started.
Worker 2 started.
Worker 3 started.
Worker 4 started.
ThreadPool started with 4 workers.

Producer 1 created Task 101. Duration: 10 sec.
Task 101 from Producer 1 added. Task duration: 10 sec.

Task 105 from Producer 1 rejected. Task duration: 5 sec. Queue duration would be: 62 sec.

ThreadPool paused.
ThreadPool resumed.

========== METRICS ==========
Worker count: 4
Created tasks: 30
Accepted tasks: 13
Rejected tasks: 17
Completed tasks: 13
=============================
```

### Пояснення синхронізації

У програмі використано два основні примітиви синхронізації.

#### Lock

`threading.Lock` використовується для захисту спільних даних від одночасної зміни декількома потоками.

До спільних даних належать:

- черга задач;
- лічильники задач;
- сумарний час задач у черзі;
- метрики виконання.

#### Умовна змінна

`threading.Condition` використовується для того, щоб робочі потоки могли очікувати появи нової задачі в черзі.

Якщо черга порожня, worker-потік не перевіряє її постійно, а переходить у стан очікування. Коли producer додає нову задачу, він викликає `notify()`, після чого один із worker-потоків прокидається і бере задачу на виконання.

Такий підхід дозволяє уникнути зайвого навантаження на процесор і забезпечує коректну синхронізацію.

### Логіка відкидання задач

Основне правило варіанта 13 реалізовано в методі `add_task()`.

Перед додаванням нової задачі програма обчислює:

```text
projected_queue_duration = current_queue_duration + new_task_duration
```

Якщо це значення більше 60 секунд, задача відкидається:

```text
projected_queue_duration > 60
```

Відкинута задача:

- не додається в чергу;
- не передається робочим потокам;
- не виконується;
- враховується окремо в метриці `Rejected tasks`.

### Режими завершення роботи

У проєкті реалізовано два режими завершення роботи пулу потоків.

#### Коректне завершення

`shutdown_graceful()` припиняє приймання нових задач, але дозволяє завершити всі задачі, які вже були прийняті в чергу.

Цей режим використовується для основного фінального запуску програми.

#### Моментальне завершення

`shutdown_immediate()` очищує чергу задач і завершує роботу пулу якнайшвидше.

Задачі, які ще чекали в черзі, відкидаються. Задачі, які вже виконуються worker-потоками, завершуються нормально, оскільки в Python небезпечно примусово зупиняти активний потік ззовні.

### Метрики

Програма обчислює такі метрики:

- кількість робочих потоків;
- кількість створених задач;
- кількість прийнятих задач;
- кількість відкинутих задач;
- кількість завершених задач;
- середній час виконання задачі;
- середній час очікування задачі в черзі;
- середня довжина черги;
- максимальний сумарний час задач у черзі.

Метрики виводяться в консоль і зберігаються у файл:

```text
metrics_report.txt
```

### Використані технології

- Python 3.9
- `threading`
- `time`
- `random`
- `dataclasses`
- `collections.deque`

### Висновок

У межах лабораторної роботи було реалізовано власний пул потоків мовою Python. Програма демонструє базові принципи паралельного програмування та синхронізації: створення робочих потоків, спільну чергу задач, безпечний доступ до спільних ресурсів, очікування задач за допомогою умовної змінної та контроль завершення роботи.

Результати запуску показують, що пул потоків коректно приймає задачі, якщо сумарний час черги не перевищує 60 секунд, і відкидає задачі, якщо додавання нової задачі порушило б це обмеження. Також реалізовано тимчасову зупинку, відновлення роботи, коректне завершення, моментальне завершення та збір метрик.