package CustomThreadPool;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

public class ThreadFactory implements java.util.concurrent.ThreadFactory {
    private static final Logger logger = Logger.getLogger(ThreadFactory.class.getName());
    private final String namePrefix;
    private final AtomicInteger threadNumber = new AtomicInteger(1);
    private final boolean daemon;
    private final int priority;

    public ThreadFactory(String namePrefix) {
        this(namePrefix, false, Thread.NORM_PRIORITY);
    }

    public ThreadFactory(String namePrefix, boolean daemon, int priority) {
        this.namePrefix = namePrefix;
        this.daemon = daemon;
        this.priority = priority;
    }

    @Override
    public Thread newThread(Runnable r) {
        String threadName = namePrefix + "-" + threadNumber.getAndIncrement();
        logger.info("[CustomThreadPool.ThreadFactory] Creating new thread: " + threadName);

        Thread thread = getThread(r, threadName);
        thread.setDaemon(daemon);
        thread.setPriority(priority);

        logger.fine("[CustomThreadPool.ThreadFactory] Thread " + threadName + " configured (daemon=" + daemon + ", priority=" + priority + ")");

        return thread;
    }

    private static Thread getThread(Runnable r, String threadName) {
        Runnable wrapper = () -> {
            Thread currentThread = Thread.currentThread();
            logger.fine("[Thread] " + currentThread.getName() + " started");

            try {
                r.run();
            } catch (Exception e) {
                logger.log(Level.SEVERE, "[Thread] " + currentThread.getName() + " encountered error", e);
                throw e;
            } finally {
                logger.fine("[Thread] " + currentThread.getName() + " finished");
            }
        };

        return new Thread(wrapper, threadName);
    }
}
