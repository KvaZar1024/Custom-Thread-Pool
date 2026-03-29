import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public class CustomThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger counter = new AtomicInteger(1);

    public CustomThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        String name = poolName + "-worker-" + counter.getAndIncrement();
        System.out.printf("[ThreadFactory] Creating new thread: %s%n", name);

        Thread t = new Thread(r, name);
        t.setDaemon(false);
        t.setUncaughtExceptionHandler((thread, ex) ->
                System.out.printf("[ThreadFactory] Thread %s terminated with exception: %s%n",
                        thread.getName(), ex.getMessage()));
        return t;
    }
}
