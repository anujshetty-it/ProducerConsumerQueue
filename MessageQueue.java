import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/** A thread-safe bounded FIFO queue implemented with a lock and conditions. */
public final class MessageQueue {
    private final ArrayDeque<Message> queue;
    private final int capacity;
    private final ReentrantLock lock;
    private final Condition notEmpty;
    private final Condition notFull;

    public MessageQueue(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Queue capacity must be greater than zero.");
        }
        this.capacity = capacity;
        this.queue = new ArrayDeque<>(capacity);
        this.lock = new ReentrantLock();
        this.notEmpty = lock.newCondition();
        this.notFull = lock.newCondition();
    }

    /** Adds a message. Waits while the bounded queue is full. */
    public void put(Message message) throws InterruptedException {
        if (message == null) {
            throw new IllegalArgumentException("Message cannot be null.");
        }

        lock.lockInterruptibly();
        try {
            while (queue.size() == capacity) {
                notFull.await();
            }
            queue.addLast(message);
            System.out.printf("[QUEUE] Added %s | Queue size: %d/%d%n",
                    message, queue.size(), capacity);
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Removes and returns the oldest message. Waits while the queue is empty. */
    public Message take() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (queue.isEmpty()) {
                notEmpty.await();
            }
            Message message = queue.removeFirst();
            System.out.printf("[QUEUE] Removed %s | Queue size: %d/%d%n",
                    message, queue.size(), capacity);
            notFull.signalAll();
            return message;
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }

    public int getCapacity() {
        return capacity;
    }

    /** Returns a safe snapshot; callers cannot modify the internal queue. */
    public List<Message> snapshot() {
        lock.lock();
        try {
            return new ArrayList<>(queue);
        } finally {
            lock.unlock();
        }
    }
}
