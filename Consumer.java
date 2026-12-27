import java.util.concurrent.atomic.AtomicInteger;

/** Consumer thread: takes messages from the queue and processes them. */
public final class Consumer implements Runnable {
    private final String consumerName;
    private final MessageQueue queue;
    private final AtomicInteger consumedCount;

    public Consumer(String consumerName, MessageQueue queue, AtomicInteger consumedCount) {
        this.consumerName = consumerName;
        this.queue = queue;
        this.consumedCount = consumedCount;
    }

    @Override
    public void run() {
        try {
            while (true) {
                Message message = queue.take();
                if (message.isPoisonPill()) {
                    System.out.printf("[%s] Received stop signal. Exiting.%n", consumerName);
                    break;
                }

                // Simulate a small amount of message-processing work.
                System.out.printf("[%s] Consumed %s%n", consumerName, message);
                consumedCount.incrementAndGet();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.printf("[%s] Interrupted; stopping.%n", consumerName);
        } catch (RuntimeException e) {
            System.err.printf("[%s] Error: %s%n", consumerName, e.getMessage());
        }
    }
}
