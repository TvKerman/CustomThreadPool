package CustomThreadPool;

import java.util.concurrent.BlockingDeque;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

public class Worker implements Runnable {
    public static final Logger logger = Logger.getLogger(Worker.class.getName());
    private static final long WAIT_TIME_FROM_MAIN_TASK_QUEUE = 10;
    private static final TimeUnit WAIT_TIME_UNIT = TimeUnit.MILLISECONDS;
    private final BlockingDeque<Runnable> taskDeque;
    private final ThreadPool pool;
    private volatile Thread executingThread ;
    private volatile boolean isRunning = false;
    private volatile boolean isWorkerBusy = false;
    private volatile long lastTaskTime;
    private final boolean core;


    public Worker(BlockingDeque<Runnable> deque, ThreadPool pool, boolean core) {
        this.taskDeque = deque;
        this.pool = pool;
        this.core = core;
    }

    @Override
    public void run() {
        if (executingThread == null) {
            setThread(Thread.currentThread());
        }
        String threadName = executingThread.getName();
        lastTaskTime = System.currentTimeMillis();
        isRunning = true;
        while (isRunning && !executingThread.isInterrupted()) {
            try {
                Runnable task = taskDeque.pollLast(WAIT_TIME_FROM_MAIN_TASK_QUEUE, WAIT_TIME_UNIT);
                if (task == null) {
                    task = stealTask();
                } else {
                    logger.info("[CustomThreadPool.Worker] " + threadName + " executes task from its queue");
                }

                if (task != null) {
                    isWorkerBusy = true;
                    task.run();
                    logger.info("[CustomThreadPool.Worker] " + threadName + " completed task");
                    isWorkerBusy = false;
                    lastTaskTime = System.currentTimeMillis();
                } else {
                    long currentIdleTime = System.currentTimeMillis() - lastTaskTime;
                    if (!core && currentIdleTime >= TimeUnit.MILLISECONDS.convert(pool.getKeepAliveTime(), pool.getTimeUnit())) {
                        logger.info("[CustomThreadPool.Worker] " + threadName + " idle timeout, stopping.");
                        break;
                    }
                }
            } catch (InterruptedException e) {
                executingThread.interrupt();
                break;
            }
        }
        logger.info("[CustomThreadPool.Worker] " + threadName + " terminated");
        pool.removeWorker(this);
    }

    private Runnable stealTask() {
        var list = pool.getDequeList();
        for (int index = 0; index < list.size(); index++) {
            var deque = list.get(index);
            if (deque == taskDeque) {
                continue;
            }
            Runnable task = deque.pollFirst();
            if (task != null) {
                logger.info("[CustomThreadPool.Worker] " + getThreadName() + " stole task from queue#" + index);
                return task;
            }
        }
        return null;
    }

    public void setThread(Thread thread) {
        executingThread = thread;
    }

    public void shutdown() {
        isRunning = false;
        if (executingThread != null) {
            executingThread.interrupt();
        }
    }

    public boolean isCore() {
        return core;
    }

    public boolean isExecuteTask() {
        return isWorkerBusy;
    }

    public String getThreadName() {
        if (executingThread != null) {
            return executingThread.getName();
        }
        return "null";
    }
}
