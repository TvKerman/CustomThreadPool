package Tests;

import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;

import CustomThreadPool.*;
import CustomThreadPool.ThreadFactory;
import PrimeTask.PrimeTask;

public class Tests {
    private static boolean VERBOSE = false;

    static {
        if (!VERBOSE) {
            Logger poolLogger = Logger.getLogger(ThreadPool.class.getName());
            poolLogger.setLevel(Level.WARNING);

            Logger factoryLogger = Logger.getLogger(ThreadFactory.class.getName());
            factoryLogger.setLevel(Level.WARNING);

            Logger workerLogger = Logger.getLogger(Worker.class.getName());
            workerLogger.setLevel(Level.WARNING);

            Logger rootLogger = Logger.getLogger("");
            rootLogger.setLevel(Level.WARNING);
        }
    }

    private static final int[] RANGES = {10_000, 50_000, 100_000, 500_000, 1_000_000};
    private static final int COUNT_RUNS = 10;
    private static final int COUNT_PRIMARY_TASK = 100;
    private static final double NANOSECONDS_IN_MILLISECONDS = 1_000_000.0;

    private static final PoolConfig[] CONFIGS = {
            new PoolConfig("Small pool", 2, 4, 5, 100, 1),
            new PoolConfig("Medium pool", 4, 8, 5, 200, 2),
            new PoolConfig("Large pool", 8, 16, 5, 500, 4),
            new PoolConfig("Aggressive pool", 16, 32, 5, 1000, 8)
    };

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Performance Test ===\n");

        testPoolConfigurations();
        testSpeedWorkComparisonWithStandardPool();
        testOverloadAndRejection();
        testMinSpareThreads();
        testKeepAliveTime();

        System.out.println("\n=== All tests completed ===");
    }

    private static void testPoolConfigurations() throws InterruptedException {
        System.out.println("=== Test 1: Pool Configuration Comparison ===\n");

        for (int range : RANGES) {
            System.out.println("Value range: " + String.format("%,d", range) +
                    "; Task count: " + String.format("%,d", COUNT_PRIMARY_TASK));
            List<Long> times = new ArrayList<>(COUNT_RUNS);
            long start = 0;
            for (int i = 0; i < COUNT_RUNS; i++) {
                int step = range / COUNT_PRIMARY_TASK;

                start = System.nanoTime();
                for (int j = 0; j < COUNT_PRIMARY_TASK; j++) {
                    int from = j * step + 1;
                    int to = (j == COUNT_PRIMARY_TASK - 1) ? range : (j + 1) * step;
                    var sequentialTask = new PrimeTask(from, to);
                    sequentialTask.call();
                }
                times.add(System.nanoTime() - start);
            }
            TestResult sequentialMergeSortResult = new TestResult("Sequential", times);
            List<TestResult> poolResults = new ArrayList<>();
            poolResults.add(sequentialMergeSortResult);
            for (PoolConfig config : CONFIGS) {
                ThreadExecutor pool = new ThreadPool(
                        config.coreSize, config.maxSize,
                        config.keepAliveTime, TimeUnit.SECONDS,
                        config.queueSize, config.minSpare,
                        RejectionPolicy.CALLER_RUNS
                );
                times.clear();
                for (int i = 0; i < COUNT_RUNS; i++) {
                    int step = range / COUNT_PRIMARY_TASK;
                    List<Future<Integer>> futures = new ArrayList<>(COUNT_PRIMARY_TASK);
                    start = System.nanoTime();
                    for (int j = 0; j < COUNT_PRIMARY_TASK; j++) {
                        int from = j * step + 1;
                        int to = (j == COUNT_PRIMARY_TASK - 1) ? range : (j + 1) * step;
                        futures.add(pool.submit( new PrimeTask(from, to)));
                    }
                    for (var future: futures) {
                        try {
                            future.get();
                        } catch (ExecutionException _) {

                        }
                    }
                    times.add(System.nanoTime() - start);
                }
                poolResults.add(new TestResult(config.name, times, sequentialMergeSortResult));
                pool.shutdown();
            }
            printTableStats(poolResults);
            System.out.println();
        }
    }

    private static void testSpeedWorkComparisonWithStandardPool() throws InterruptedException {
        System.out.println("=== Test 2: The speed of work in comparison with the standard pool ===\n");
        for (int range : RANGES) {
            System.out.println("Value range: " + String.format("%,d", range) +
                    "; Task count: " + String.format("%,d", COUNT_PRIMARY_TASK));
            List<TestResult> poolResults = new ArrayList<>();
            for (PoolConfig config : CONFIGS) {
                long start = 0;
                List<Long> times = new ArrayList<>(COUNT_RUNS);
                ThreadPoolExecutor standardPool = new ThreadPoolExecutor(
                        config.coreSize,
                        config.maxSize,
                        config.keepAliveTime,
                        TimeUnit.SECONDS,
                        new LinkedBlockingQueue<>()
                );
                for (int i = 0; i < COUNT_RUNS; i++) {
                    int step = range / COUNT_PRIMARY_TASK;
                    List<Future<Integer>> futures = new ArrayList<>(COUNT_PRIMARY_TASK);
                    start = System.nanoTime();
                    for (int j = 0; j < COUNT_PRIMARY_TASK; j++) {
                        int from = j * step + 1;
                        int to = (j == COUNT_PRIMARY_TASK - 1) ? range : (j + 1) * step;
                        futures.add(standardPool.submit( new PrimeTask(from, to)));
                    }
                    for (var future: futures) {
                        try {
                            future.get();
                        } catch (ExecutionException _) {

                        }
                    }
                    times.add(System.nanoTime() - start);
                }
                poolResults.add(new TestResult("Standard " + config.name, times));
                standardPool.shutdown();

                ThreadExecutor pool = new ThreadPool(
                        config.coreSize, config.maxSize,
                        config.keepAliveTime, TimeUnit.SECONDS,
                        config.queueSize, config.minSpare,
                        RejectionPolicy.CALLER_RUNS
                );
                times.clear();
                for (int i = 0; i < COUNT_RUNS; i++) {
                    int step = range / COUNT_PRIMARY_TASK;
                    List<Future<Integer>> futures = new ArrayList<>(COUNT_PRIMARY_TASK);
                    start = System.nanoTime();
                    for (int j = 0; j < COUNT_PRIMARY_TASK; j++) {
                        int from = j * step + 1;
                        int to = (j == COUNT_PRIMARY_TASK - 1) ? range : (j + 1) * step;
                        futures.add(pool.submit(new PrimeTask(from, to)));
                    }
                    for (var future : futures) {
                        try {
                            future.get();
                        } catch (ExecutionException _) {

                        }
                    }
                    times.add(System.nanoTime() - start);
                }
                poolResults.add(new TestResult(config.name, times, poolResults.getLast()));
                pool.shutdown();
            }
            printTableStats(poolResults);
            System.out.println();
        }
    }

    private static void testOverloadAndRejection() throws InterruptedException {
        System.out.println("\n=== Test 3: Overload and Rejection Policy ===\n");

        ThreadPool pool = new ThreadPool(
                1,
                2,
                2,
                TimeUnit.SECONDS,
                3,
                0,
                RejectionPolicy.CALLER_RUNS
        );

        System.out.println("Submitting 20 heavy tasks (each takes 1s)...");
        CountDownLatch latch = new CountDownLatch(20);
        long start = System.currentTimeMillis();

        for (int i = 0; i < 20; i++) {
            final int taskId = i;
            pool.execute(() -> {
                try {
                    System.out.printf("  Task %d started in %s%n",
                            taskId, Thread.currentThread().getName());
                    Thread.sleep(1000);
                    System.out.printf("  Task %d completed%n", taskId);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        long duration = System.currentTimeMillis() - start;
        System.out.printf("\nAll tasks completed in %.2f seconds%n", duration / 1000.0);
        pool.printStats();
        pool.shutdown();
    }

    private static void testMinSpareThreads() throws InterruptedException {
        System.out.println("\n=== Test 4: MinSpareThreads Behavior ===\n");

        ThreadPool pool = new ThreadPool(
                1,
                5,
                3,
                TimeUnit.SECONDS,
                10,
                3,
                RejectionPolicy.ABORT
        );

        System.out.println("Waiting 5 seconds to let monitor create spare threads...");
        Thread.sleep(5000);

        System.out.println("\nSubmitting 10 short tasks...");
        CountDownLatch latch = new CountDownLatch(10);

        for (int i = 0; i < 10; i++) {
            pool.execute(() -> {
                try {
                    Thread.sleep(200);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        System.out.println("\nAfter tasks:");
        pool.printStats();
        pool.shutdown();

    }

    private static void testKeepAliveTime() throws InterruptedException {
        System.out.println("\n=== Test 5: KeepAliveTime Behavior ===\n");

        ThreadPool pool = new ThreadPool(
                1,
                3,
                2,
                TimeUnit.SECONDS,
                5,
                1,
                RejectionPolicy.ABORT
        );

        System.out.println("Creating load to spawn non-core threads...");

        CountDownLatch latch = new CountDownLatch(6);
        for (int i = 0; i < 6; i++) {
            pool.execute(() -> {
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await();
        System.out.println("After tasks (all threads should be idle):");
        pool.printStats();

        System.out.println("\nWaiting " + pool.getKeepAliveTime() + " seconds for idle timeout...");
        Thread.sleep(3000);

        System.out.println("After idle timeout (non-core threads should terminate):");
        pool.printStats();

        pool.shutdown();
    }

    private static void printTableStats(List<TestResult> results) {
        System.out.printf("%-30s %-16s %-16s %-16s %-16s%n",
                "Test case", "Avg Time", "Max Time", "Min Time", "Std Dev");
        for (var result: results) {
            System.out.printf(result.toString());
        }
    }

    static class TestResult {
        String testName;
        double avgTime;
        double maxTime;
        double minTime;
        double stdDev;

        boolean isSetStandardValue;
        double standardAvgTime;
        double standardMaxTime;
        double standardMinTime;

        TestResult(String name, List<Long> times) {
            double avg = times.stream().mapToLong(Long::longValue).average().orElse(0);
            long min = times.stream().mapToLong(Long::longValue).min().orElse(0);
            long max = times.stream().mapToLong(Long::longValue).max().orElse(0);
            double variance = times.stream().mapToDouble(t -> Math.pow(t - avg, 2)).average().orElse(0);
            double stdDev = Math.sqrt(variance);

            testName = name;
            avgTime = avg / NANOSECONDS_IN_MILLISECONDS;
            maxTime = max / NANOSECONDS_IN_MILLISECONDS;
            minTime = min / NANOSECONDS_IN_MILLISECONDS;
            this.stdDev = stdDev / NANOSECONDS_IN_MILLISECONDS;
            isSetStandardValue = false;
        }

        TestResult(String name, List<Long> times, TestResult standardResult) {
            this(name, times);
            standardAvgTime = standardResult.avgTime;
            standardMaxTime = standardResult.maxTime;
            standardMinTime = standardResult.minTime;
            isSetStandardValue = true;
        }

        public String toString() {
            if (isSetStandardValue) {
                return String.format("%-30s: %3.2f ms (x%-4.2f); %3.2f ms (x%-4.2f); %3.2f ms (x%-4.2f); %3.2f ms%n",
                        testName,
                        avgTime,
                        standardAvgTime / avgTime,
                        maxTime,
                        standardMaxTime / maxTime,
                        minTime,
                        standardMinTime / minTime,
                        stdDev);
            }
            return  String.format("%-30s: %3.2f ms%7s ; %3.2f ms%7s ; %3.2f ms%7s ; %3.2f ms%n",
                    testName,
                    avgTime,
                    "",
                    maxTime,
                    "",
                    minTime,
                    "",
                    stdDev);
        }
    }

    static class PoolConfig {
        String name;
        int coreSize;
        int maxSize;
        long keepAliveTime;
        int queueSize;
        int minSpare;

        PoolConfig(String name, int coreSize, int maxSize,
                   long keepAliveTime, int queueSize, int minSpare) {
            this.name = name;
            this.coreSize = coreSize;
            this.maxSize = maxSize;
            this.keepAliveTime = keepAliveTime;
            this.queueSize = queueSize;
            this.minSpare = minSpare;
        }
    }
}