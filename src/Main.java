import CustomThreadPool.RejectionPolicy;
import CustomThreadPool.ThreadExecutor;
import CustomThreadPool.ThreadPool;
import PrimeTask.PrimeTask;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

public class Main {
    public static void main(String[] args) throws ExecutionException, InterruptedException {
        ThreadExecutor pool = new ThreadPool(16, 32, 5, TimeUnit.SECONDS, 100, 1, RejectionPolicy.ABORT);
        List<Future<Integer>> futures = new ArrayList<>();
        int range = 1_000_000;
        int tasks = 100;
        var step = range / tasks;
        for (int i = 0; i < tasks; i++) {
            int from = i * step + 1;
            int to = (i == tasks - 1) ? range : (i + 1) * step;
            futures.add(pool.submit( new PrimeTask(from, to)));
        }
        int result = 0;
        for (var future: futures) {
            result += future.get();
        }
        System.out.println("Count prime number in range [0; " + range + "]: " + result);
        pool.shutdown();
    }
}