package PrimeTask;

import java.util.concurrent.Callable;

public class PrimeTask implements Callable<Integer> {
    private final int start;
    private final int end;

    public PrimeTask(int start, int end) {
        this.start = start;
        this.end = end;

    }

    @Override
    public Integer call() {
        int count = 0;
        for (int i = start; i <= end; i++) {
            if (isPrime(i)) count++;
        }
        return count;
    }

    private boolean isPrime(int n) {
        if (n < 2) return false;
        if (n == 2) return true;
        if (n % 2 == 0) return false;
        for (int i = 3; i * i <= n; i += 2) {
            if (n % i == 0) return false;
        }
        return true;
    }
}
