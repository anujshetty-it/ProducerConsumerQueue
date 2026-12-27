# Producer-Consumer Message Queue (Java)

A console-based Java multithreading project that simulates multiple producers adding messages to a bounded FIFO queue and multiple consumers processing them.

## Requirements
- JDK 17 or newer (the code uses standard Java APIs and is compatible with Java 8+).

## Files
- `Main.java` – menu, input validation, thread creation, shutdown, and summary.
- `Message.java` – immutable message model and consumer stop signal.
- `MessageQueue.java` – bounded FIFO queue protected by `ReentrantLock` and `Condition` objects.
- `Producer.java` – producer thread task.
- `Consumer.java` – consumer thread task.

## Compile
Open a terminal in this folder and run:

```bash
javac Main.java Message.java MessageQueue.java Producer.java Consumer.java
```

## Run

```bash
java Main
```

Choose `1` to start a simulation, enter the queue capacity, number of producers, number of consumers, and messages per producer. Choose `2` to exit.

## Concurrency design
- `ReentrantLock` protects all access to the internal `ArrayDeque`.
- `notFull` makes producers wait while the queue is full.
- `notEmpty` makes consumers wait while the queue is empty.
- `while` loops recheck conditions after waking, which is safe with spurious wakeups.
- `AtomicInteger` safely assigns unique message IDs and tracks totals.
- One poison-pill message per consumer provides an orderly shutdown after all producers finish.

## Example test
Try capacity `3`, producers `2`, consumers `2`, and messages per producer `5`. The expected totals are 10 produced, 10 consumed, 0 remaining, and final status `SUCCESS`. Thread output order can differ on each run.
