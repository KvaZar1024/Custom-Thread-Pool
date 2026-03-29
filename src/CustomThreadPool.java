import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class CustomThreadPool implements CustomExecutor {

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int perWorkerQueueSize;
    private final int minSpareThreads;

    private final CustomThreadFactory threadFactory;
    private final RejectedTaskHandler rejectionHandler;

    private final List<Worker> workers = new ArrayList<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition allTerminated = lock.newCondition();
    private volatile boolean shutdown = false;
    private final AtomicInteger rrIndex = new AtomicInteger(0);

    public CustomThreadPool(int corePoolSize,
                            int maxPoolSize,
                            long keepAliveTime,
                            TimeUnit timeUnit,
                            int queueSize,
                            int minSpareThreads,
                            String poolName,
                            RejectedTaskHandler rejectionHandler) {

        if (corePoolSize <= 0)
            throw new IllegalArgumentException("corePoolSize must be > 0");
        if (maxPoolSize < corePoolSize)
            throw new IllegalArgumentException("maxPoolSize must be >= corePoolSize");
        if (queueSize <= 0)
            throw new IllegalArgumentException("queueSize must be > 0");
        if (minSpareThreads < 0)
            throw new IllegalArgumentException("minSpareThreads must be >= 0");

        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.perWorkerQueueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.threadFactory = new CustomThreadFactory(poolName);
        this.rejectionHandler = rejectionHandler;

        lock.lock();
        try {
            for (int i = 0; i < corePoolSize; i++) {
                addWorkerLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void execute(Runnable command) {
        if (command == null) throw new NullPointerException("command must not be null");

        lock.lock();
        try {
            if (shutdown) {
                rejectionHandler.reject(command, this);
                return;
            }

            int n = workers.size();
            if (n > 0) {
                int idx = Math.abs(rrIndex.getAndIncrement() % n);
                Worker target = workers.get(idx);
                if (target.taskQueue.offer(command)) {
                    System.out.printf("[Pool] Task accepted into queue #%d: %s%n", idx, command);
                    ensureMinSpareThreadsLocked();
                    return;
                }
            }

            if (workers.size() < maxPoolSize) {
                Worker fresh = addWorkerLocked();
                fresh.taskQueue.offer(command);
                System.out.printf("[Pool] Task accepted into new queue #%d: %s%n",
                        workers.size() - 1, command);
                ensureMinSpareThreadsLocked();
                return;
            }

            rejectionHandler.reject(command, this);

        } finally {
            lock.unlock();
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        FutureTask<T> ft = new FutureTask<>(callable);
        execute(ft);
        return ft;
    }

    @Override
    public void shutdown() {
        lock.lock();
        try {
            if (!shutdown) {
                shutdown = true;
                System.out.println("[Pool] Shutdown initiated — no new tasks accepted. " +
                        "Waiting for queued tasks to complete.");
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void shutdownNow() {
        lock.lock();
        try {
            shutdown = true;
            System.out.println("[Pool] ShutdownNow — interrupting all workers and draining queues.");
            for (Worker w : workers) {
                w.taskQueue.clear();
                w.thread.interrupt();
            }
        } finally {
            lock.unlock();
        }
    }

    public boolean isShutdown() {
        return shutdown;
    }

    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        lock.lock();
        try {
            while (!workers.isEmpty()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) return false;
                allTerminated.await(remaining, TimeUnit.NANOSECONDS);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    private Worker addWorkerLocked() {
        Worker w = new Worker();
        workers.add(w);
        w.thread.start();
        return w;
    }

    private void ensureMinSpareThreadsLocked() {
        long idle = workers.stream().filter(w -> w.taskQueue.isEmpty()).count();
        while (idle < minSpareThreads && workers.size() < maxPoolSize) {
            addWorkerLocked();
            idle++;
        }
    }

    void onWorkerTerminated(Worker worker) {
        lock.lock();
        try {
            workers.remove(worker);
            System.out.printf("[Pool] Worker removed. Active workers: %d%n", workers.size());
            if (workers.isEmpty()) {
                allTerminated.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    class Worker implements Runnable {

        final Thread thread;
        final BlockingQueue<Runnable> taskQueue;

        Worker() {
            this.taskQueue = new LinkedBlockingQueue<>(perWorkerQueueSize);
            this.thread = threadFactory.newThread(this);
        }

        @Override
        public void run() {
            String name = Thread.currentThread().getName();
            try {
                runLoop(name);
            } finally {
                System.out.printf("[Worker] %s terminated.%n", name);
                onWorkerTerminated(this);
            }
        }

        private void runLoop(String name) {
            while (!Thread.currentThread().isInterrupted()) {

                Runnable task;
                try {
                    task = taskQueue.poll(keepAliveTime, timeUnit);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }

                if (task == null) {
                    lock.lock();
                    try {
                        if (workers.size() > corePoolSize) {
                            System.out.printf("[Worker] %s idle timeout, stopping.%n", name);
                            return;
                        }
                        if (shutdown) {
                            return;
                        }
                    } finally {
                        lock.unlock();
                    }
                    continue;
                }

                System.out.printf("[Worker] %s executes %s%n", name, task);
                try {
                    task.run();
                } catch (Exception ex) {
                    System.out.printf("[Worker] %s — exception in task %s: %s%n",
                            name, task, ex.getMessage());
                }

                if (shutdown && taskQueue.isEmpty()) {
                    return;
                }
            }
        }
    }
}
