public class DiscardPolicy implements RejectedTaskHandler {

    @Override
    public void reject(Runnable task, CustomThreadPool pool) {
        System.out.printf("[Rejected] Task %s was silently discarded.%n", task);
    }
}
