import java.util.ArrayList;
import java.util.List;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicInteger;

/** Entry point and console menu for the Producer-Consumer Message Queue project. */
public class Main {
    private static final int MAX_THREADS = 50;
    private static final int MAX_MESSAGES_PER_PRODUCER = 10000;

    public static void main(String[] args) {
        try (Scanner scanner = new Scanner(System.in)) {
            System.out.println("===============================================");
            System.out.println("       PRODUCER-CONSUMER MESSAGE QUEUE");
            System.out.println("===============================================");

            boolean running = true;
            while (running) {
                System.out.println("\n--------------- MAIN MENU ----------------");
                System.out.println("1. Start simulation");
                System.out.println("2. Exit");
                int choice = readInt(scanner, "Enter your choice: ", 1, 2);

                switch (choice) {
                    case 1:
                        runSimulation(scanner);
                        break;
                    case 2:
                        running = false;
                        System.out.println("Thank you for using the application.");
                        break;
                    default:
                        // The input validator makes this branch unreachable.
                        System.out.println("Invalid menu choice.");
                }
            }
        }
    }

    private static void runSimulation(Scanner scanner) {
        int capacity = readInt(scanner, "Enter bounded queue capacity: ", 1, 10000);
        int producerCount = readInt(scanner, "Enter number of producers: ", 1, MAX_THREADS);
        int consumerCount = readInt(scanner, "Enter number of consumers: ", 1, MAX_THREADS);
        int messagesPerProducer = readInt(scanner,
                "Enter messages per producer: ", 0, MAX_MESSAGES_PER_PRODUCER);

        MessageQueue queue = new MessageQueue(capacity);
        AtomicInteger nextMessageId = new AtomicInteger(1);
        AtomicInteger producedCount = new AtomicInteger(0);
        AtomicInteger consumedCount = new AtomicInteger(0);

        List<Thread> producerThreads = new ArrayList<>();
        List<Thread> consumerThreads = new ArrayList<>();

        System.out.println("\n============== SIMULATION STARTED ==============");
        System.out.printf("Capacity: %d | Producers: %d | Consumers: %d | Messages/producer: %d%n",
                capacity, producerCount, consumerCount, messagesPerProducer);

        // Start consumers first so they are ready to receive messages.
        for (int i = 1; i <= consumerCount; i++) {
            Thread thread = new Thread(
                    new Consumer("Consumer-" + i, queue, consumedCount), "Consumer-" + i);
            consumerThreads.add(thread);
            thread.start();
        }

        // Start all producers.
        for (int i = 1; i <= producerCount; i++) {
            Thread thread = new Thread(
                    new Producer("Producer-" + i, queue, messagesPerProducer,
                            nextMessageId, producedCount), "Producer-" + i);
            producerThreads.add(thread);
            thread.start();
        }

        try {
            // Wait until every producer has finished adding its messages.
            joinAll(producerThreads);

            // Send one stop signal to each consumer, after all real messages.
            for (int i = 0; i < consumerCount; i++) {
                queue.put(Message.poisonPill());
            }

            // Wait until all consumers have processed their messages and stopped.
            joinAll(consumerThreads);

            int produced = producedCount.get();
            int consumed = consumedCount.get();
            int remaining = queue.size();

            System.out.println("\n============== SIMULATION SUMMARY ==============");
            System.out.println("Total messages expected : " + (producerCount * messagesPerProducer));
            System.out.println("Total messages produced : " + produced);
            System.out.println("Total messages consumed : " + consumed);
            System.out.println("Messages remaining      : " + remaining);
            System.out.println("Queue capacity          : " + queue.getCapacity());

            if (produced == consumed && remaining == 0
                    && produced == producerCount * messagesPerProducer) {
                System.out.println("Final status             : SUCCESS");
            } else {
                System.out.println("Final status             : CHECK REQUIRED");
            }
            System.out.println("=================================================");
        } catch (InterruptedException e) {
            // Stop all workers if the main thread is interrupted.
            for (Thread thread : producerThreads) {
                thread.interrupt();
            }
            for (Thread thread : consumerThreads) {
                thread.interrupt();
            }
            Thread.currentThread().interrupt();
            System.err.println("Simulation was interrupted. Please run it again.");
        }
    }

    private static void joinAll(List<Thread> threads) throws InterruptedException {
        for (Thread thread : threads) {
            thread.join();
        }
    }

    /** Reads and validates an integer, safely rejecting text and out-of-range values. */
    private static int readInt(Scanner scanner, String prompt, int minimum, int maximum) {
        while (true) {
            System.out.print(prompt);
            String input = scanner.nextLine().trim();
            try {
                int value = Integer.parseInt(input);
                if (value < minimum || value > maximum) {
                    System.out.printf("Please enter a number between %d and %d.%n", minimum, maximum);
                } else {
                    return value;
                }
            } catch (NumberFormatException e) {
                System.out.println("Invalid input. Please enter a whole number.");
            }
        }
    }
}
