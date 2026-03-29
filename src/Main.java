import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

public class Main {

    private static final int CORE_POOL_SIZE = 2;
    private static final int MAX_POOL_SIZE = 4;
    private static final long KEEP_ALIVE_TIME = 5;
    private static final int QUEUE_SIZE = 3;
    private static final int MIN_SPARE_THREADS = 1;

    private static final AtomicInteger taskCounter = new AtomicInteger(1);

    public static void main(String[] args) throws Exception {

        separator("START");
        CustomThreadPool pool = new CustomThreadPool(
                CORE_POOL_SIZE,
                MAX_POOL_SIZE,
                KEEP_ALIVE_TIME, TimeUnit.SECONDS,
                QUEUE_SIZE,
                MIN_SPARE_THREADS,
                "MyPool",
                new DiscardPolicy()
        );

        separator("Normal load");
        for (int i = 0; i < 4; i++) {
            pool.execute(makeTask("normal", 300));
        }
        Thread.sleep(600);

        separator("Burst load");
        for (int i = 0; i < 8; i++) {
            pool.execute(makeTask("burst", 600));
        }
        Thread.sleep(800);

        separator("Overload (discard)");
        for (int i = 0; i < 20; i++) {
            pool.execute(makeTask("overload", 800));
        }
        Thread.sleep(2000);

        separator("Submit() with Callable");
        List<Future<String>> futures = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final int id = taskCounter.getAndIncrement();
            futures.add(pool.submit(() -> {
                String name = Thread.currentThread().getName();
                System.out.printf("[Task] Callable #%d running on %s%n", id, name);
                Thread.sleep(200);
                return "result-" + id;
            }));
        }
        for (Future<String> f : futures) {
            System.out.println("[Main] Future result: " + f.get(5, TimeUnit.SECONDS));
        }

        separator("Wait for non-core threads to exit");
        System.out.println("[Main] Waiting " + (KEEP_ALIVE_TIME + 2) + "s for idle threads to stop...");
        Thread.sleep(TimeUnit.SECONDS.toMillis(KEEP_ALIVE_TIME + 2));

        separator("Shutdown");
        for (int i = 0; i < 4; i++) {
            pool.execute(makeTask("shutdown-drain", 200));
        }
        pool.shutdown();

        pool.execute(makeTask("after-shutdown", 100));

        boolean terminated = pool.awaitTermination(15, TimeUnit.SECONDS);
        System.out.println("[Main] Pool terminated cleanly: " + terminated);

        separator("END");
    }

    private static Runnable makeTask(String label, long sleepMs) {
        int id = taskCounter.getAndIncrement();
        return new Runnable() {
            @Override
            public void run() {
                String thread = Thread.currentThread().getName();
                System.out.printf("[Task] #%d (%s) START  on %s%n", id, label, thread);
                try {
                    Thread.sleep(sleepMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    System.out.printf("[Task] #%d (%s) INTERRUPTED on %s%n", id, label, thread);
                    return;
                }
                System.out.printf("[Task] #%d (%s) FINISH on %s%n", id, label, thread);
            }

            @Override
            public String toString() {
                return String.format("Task#%d(%s)", id, label);
            }
        };
    }

    private static void separator(String title) {
        System.out.printf("%n========== %s ==========%n", title);
    }
}
