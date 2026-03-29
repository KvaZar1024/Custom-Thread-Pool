@FunctionalInterface
public interface RejectedTaskHandler {
    void reject(Runnable task, CustomThreadPool pool);
}
