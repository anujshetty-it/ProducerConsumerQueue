import java.util.concurrent.atomic.AtomicInteger;

/** Producer thread: creates a fixed number of messages and places them in the queue. */
public final class Producer implements Runnable {
    private final String producerName;
    private final MessageQueue queue;
    private final int messagesToProduce;
    private final AtomicInteger nextMessageId;
    private final AtomicInteger producedCount;

    public Producer(String producerName, MessageQueue queue, int messagesToProduce,
                    AtomicInteger nextMessageId, AtomicInteger producedCount) {
        this.producerName = producerName;
        this.queue = queue;
        this.messagesToProduce = messagesToProduce;
        this.nextMessageId = nextMessageId;
        this.producedCount = producedCount;
    }

    @Override
    public void run() {
        try {
            for (int i = 0; i < messagesToProduce; i++) {
                int id = nextMessageId.getAndIncrement();
                Message message = new Message(id, "Created by " + producerName);
                queue.put(message);
                producedCount.incrementAndGet();
                System.out.printf("[%s] Produced %s%n", producerName, message);
            }
            System.out.printf("[%s] Finished producing.%n", producerName);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.printf("[%s] Interrupted; stopping.%n", producerName);
        } catch (RuntimeException e) {
            System.err.printf("[%s] Error: %s%n", producerName, e.getMessage());
        }
    }
}
