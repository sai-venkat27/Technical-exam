# Producer–Consumer Problem in Java

A Java multithreading example using a bounded `BlockingQueue`.

## Requirements

- 2 producer threads
- 3 consumer threads
- Shared queue capacity: 10
- Each producer creates 100 orders
- Total orders: 200
- Poison pills for clean consumer shutdown
- Blocking operations instead of busy waiting

## Files

- `ProducerConsumer.java` — complete Java implementation.

## How it works

1. An `ArrayBlockingQueue` of capacity 10 is shared by all threads.
2. Two producers each create 100 uniquely numbered orders.
3. Three consumers retrieve and process orders from the queue.
4. `put()` blocks automatically when the queue is full.
5. `take()` blocks automatically when the queue is empty.
6. The main thread waits for both producers to finish.
7. It then inserts three poison pills (`-1`), one for each consumer.
8. Each consumer exits after receiving a poison pill, and the main thread waits for all consumers to finish.

## Compile and run

Requires a JDK.

```bash
javac ProducerConsumer.java
java ProducerConsumer
```

The order of log messages may vary because the threads run concurrently. The final summary should report 200 processed orders.

## Why there is no busy waiting

The program does not repeatedly poll the queue. `BlockingQueue.put()` and `BlockingQueue.take()` wait efficiently when the queue is full or empty, respectively.
