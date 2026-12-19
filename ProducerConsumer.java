import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ProducerConsumer {

    private static final int PRODUCER_COUNT = 2;
    private static final int CONSUMER_COUNT = 3;
    private static final int QUEUE_CAPACITY = 10;
    private static final int ORDERS_PER_PRODUCER = 100;
    private static final int POISON_PILL = -1;

    private static final BlockingQueue<Integer> queue =
            new ArrayBlockingQueue<>(QUEUE_CAPACITY);

    private static final AtomicInteger processedOrders =
            new AtomicInteger(0);

    static class Producer implements Runnable {
        private final int producerId;

        Producer(int producerId) {
            this.producerId = producerId;
        }

        @Override
        public void run() {
            try {
                for (int i = 1; i <= ORDERS_PER_PRODUCER; i++) {
                    int orderId = producerId * 1000 + i;

                    // put() blocks when the bounded queue is full.
                    queue.put(orderId);

                    System.out.println(
                            "Producer " + producerId
                                    + " produced order " + orderId
                    );
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.err.println(
                        "Producer " + producerId + " was interrupted."
                );
            }
        }
    }

    static class Consumer implements Runnable {
        private final int consumerId;

        Consumer(int consumerId) {
            this.consumerId = consumerId;
        }

        @Override
        public void run() {
            try {
                while (true) {
                    // take() blocks when the queue is empty.
                    int orderId = queue.take();

                    if (orderId == POISON_PILL) {
                        System.out.println(
                                "Consumer " + consumerId + " stopped."
                        );
                        break;
                    }

                    // Simulate processing the order.
                    System.out.println(
                            "Consumer " + consumerId
                                    + " processed order " + orderId
                    );
                    processedOrders.incrementAndGet();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                System.err.println(
                        "Consumer " + consumerId + " was interrupted."
                );
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        ExecutorService producerPool =
                Executors.newFixedThreadPool(PRODUCER_COUNT);
        ExecutorService consumerPool =
                Executors.newFixedThreadPool(CONSUMER_COUNT);

        // Start all consumers first so they can receive orders.
        for (int i = 1; i <= CONSUMER_COUNT; i++) {
            consumerPool.execute(new Consumer(i));
        }

        // Start the two producers.
        for (int i = 1; i <= PRODUCER_COUNT; i++) {
            producerPool.execute(new Producer(i));
        }

        // Wait until both producers have finished producing.
        producerPool.shutdown();
        producerPool.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);

        // One poison pill per consumer ensures every consumer can stop.
        for (int i = 0; i < CONSUMER_COUNT; i++) {
            queue.put(POISON_PILL);
        }

        // Wait until all consumers have processed their work and stopped.
        consumerPool.shutdown();
        consumerPool.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);

        System.out.println("--------------------------------");
        System.out.println("Expected orders: "
                + (PRODUCER_COUNT * ORDERS_PER_PRODUCER));
        System.out.println("Processed orders: " + processedOrders.get());
        System.out.println("All producer and consumer threads finished.");
    }
}
