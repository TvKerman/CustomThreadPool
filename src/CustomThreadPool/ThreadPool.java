package CustomThreadPool;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

public class ThreadPool implements ThreadExecutor {
    private static final Logger logger = Logger.getLogger(ThreadPool.class.getName());

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int queueSize;
    private final int minSpareThreads;
    private final RejectionPolicy rejectionPolicy;

    private final List<BlockingDeque<Runnable>> dequeList;

    private final List<Worker> workers = new CopyOnWriteArrayList<>();
    private final AtomicInteger dequeIndex;
    private final ThreadFactory threadFactory;

    private volatile boolean isShutdown = false;
    private final Object poolLock = new Object();

    public ThreadPool(int corePoolSize, int maxPoolSize, long keepAliveTime, TimeUnit timeUnit, int queueSize, int minSpareThreads, RejectionPolicy rejectionPolicy) {
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.rejectionPolicy = rejectionPolicy;
        this.dequeIndex = new AtomicInteger(0);

        threadFactory = new ThreadFactory("CustomWorker");
        dequeList = new ArrayList<>(maxPoolSize);
        for (int i = 0; i < maxPoolSize; i++) {
            dequeList.add(new LinkedBlockingDeque<>(queueSize));
        }
        for (int i = 0; i < corePoolSize; i++) {
            addWorker(true);
        }

        startSpareThreadMonitor();
    }

    private void startSpareThreadMonitor() {
        Thread monitor = new Thread(() -> {
            while (!isShutdown) {
                try {
                    Thread.sleep(1000);

                    int idleWorkers = workers.size() - getActiveCount();
                    if (idleWorkers < minSpareThreads && workers.size() < maxPoolSize) {
                        synchronized (poolLock) {
                            int needed = minSpareThreads - idleWorkers;
                            int toCreate = Math.min(needed, maxPoolSize - workers.size());
                            logger.info("[Monitor] Maintaining minSpareThreads: " +
                                    "idle=" + idleWorkers + "/" + minSpareThreads +
                                    ", creating " + toCreate + " workers");
                            for (int i = 0; i < toCreate; i++) {
                                addWorker(false);
                            }
                        }
                    }
                } catch (InterruptedException e) {
                    logger.info("[Monitor] Monitor interrupted");
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }, "PoolMonitor");

        monitor.setDaemon(true);
        monitor.start();
    }

    private void addWorker(boolean core) {
        synchronized (poolLock) {
            if (workers.size() >= maxPoolSize || isShutdown) {
                return;
            }
            Worker worker = new Worker(dequeList.get(workers.size()), this, core);
            Thread thread = threadFactory.newThread(worker);
            worker.setThread(thread);
            workers.add(worker);
            thread.start();
            logger.info("[Pool] Added new " + (core ? "core" : "non-core") + " worker. Total: " + workers.size());
        }
    }

    private BlockingDeque<Runnable> selectDeque() {
        int index = dequeIndex.getAndIncrement() % workers.size();
        return dequeList.get(index);
    }

    @Override
    public void execute(Runnable command) {
        if (isShutdown) {
            throw new RejectedExecutionException("Pool is shutdown");
        }
        BlockingDeque<Runnable> selectedDeque = selectDeque();
        boolean offered = selectedDeque.offer(command);

        if (offered) {
            logger.info("[Pool] Task accepted into queue #" + dequeList.indexOf(selectedDeque));

            checkPoolSize();
        } else {
            handleRejectedTask(command);
        }
    }

    private void handleRejectedTask(Runnable task) {
        logger.warning("[Pool] Task rejected! Queue full, all workers busy");

        switch (rejectionPolicy) {
            case ABORT:
                throw new RejectedExecutionException("Task rejected");

            case CALLER_RUNS:
                logger.info("[Pool] Executing task in caller thread");
                task.run();
                break;

            case DISCARD:
                logger.info("[Pool] Discarding task");
                break;

            case DISCARD_OLDEST:
                logger.info("[Pool] Discarding oldest task");
                dequeList.stream()
                        .max(Comparator.comparingInt(BlockingQueue::size))
                        .ifPresent(deque -> {
                            deque.poll();
                            deque.offer(task);
                        });
                break;
        }
    }

    private void checkPoolSize() {
        int activeWorkers = getActiveCount();
        int currentSize = workers.size();

        int idleWorkers = currentSize - activeWorkers;
        if (idleWorkers < minSpareThreads && currentSize < maxPoolSize) {
            int needed = minSpareThreads - idleWorkers;
            int countAddedWorkers = 0;
            for (int i = 0; i < needed && workers.size() < maxPoolSize; i++) {
                addWorker(false);
                countAddedWorkers++;
            }
            logger.info("[Pool] Added " + countAddedWorkers + " workers to maintain minSpareThreads");
        }
    }

    public List<BlockingDeque<Runnable>> getDequeList() {
        return dequeList;
    }

    public void removeWorker(Worker worker) {
        workers.remove(worker);
        logger.info("[Pool] CustomThreadPool.Worker removed. Remaining: " + workers.size());

        if (!isShutdown && workers.size() < corePoolSize) {
            addWorker(true);
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        logger.info("[Pool] Shutdown initiated");
        isShutdown = true;

        for (Worker worker : workers) {
            worker.shutdown();
        }
    }

    @Override
    public void shutdownNow() {
        shutdown();

        for (var deque: dequeList) {
            deque.clear();
        }
    }

    public long getKeepAliveTime() {
        return keepAliveTime;
    }

    public TimeUnit getTimeUnit() {
        return timeUnit;
    }

    public int getActiveCount() {
        return (int) workers.stream()
                .filter(Worker::isExecuteTask)
                .count();
    }

    public int getPoolSize() {
        return workers.size();
    }

    public int getTotalTasks() {
        return dequeList.stream()
                .mapToInt(BlockingDeque::size)
                .sum();
    }

    public void printStats() {
        System.out.println("=== Thread Pool Statistics ===");
        System.out.println("Core Pool Size: " + corePoolSize);
        System.out.println("Max Pool Size: " + maxPoolSize);
        System.out.println("Current Pool Size: " + workers.size());
        System.out.println("Active Threads: " + getActiveCount());
        System.out.println("Idle Threads: " + (workers.size() - getActiveCount()));
        System.out.println("Min Spare Threads: " + minSpareThreads);
        System.out.println("Keep Alive Time: " + timeUnit.toMillis(keepAliveTime) + " ms");
        System.out.println("Queue Size per Worker: " + queueSize);

        System.out.println("\n--- Queue Statistics ---");
        int totalQueued = 0;
        for (int i = 0; i < maxPoolSize; i++) {
            int size = dequeList.get(i).size();
            totalQueued += size;
            System.out.println("  Queue #" + i + ": " + size + " tasks");
        }
        System.out.println("Total Queue Tasks: " + totalQueued);

        System.out.println("\n--- Worker Details ---");
        for (Worker worker : workers) {
            System.out.println("  " + worker.getThreadName() + ": " +
                    (worker.isExecuteTask() ? "BUSY" : "IDLE") +
                    " (" + (worker.isCore() ? "core" : "non-core") + ")");
        }
        System.out.println("============================\n");
    }
}
