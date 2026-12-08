package tasks;

import java.util.ArrayList;
import java.util.List;

/**
 * Computes all prime numbers within an inclusive range [start, end].
 */
public class PrimeNumberTask {

    private static final long MAX_RANGE = 10_000_000L;
    private static final int DISPLAY_LIMIT = 500;

    public static String execute(long start, long end) {
        if (end < start) {
            throw new IllegalArgumentException("End value (" + end + ") must be >= start value (" + start + ")");
        }
        if (end - start > MAX_RANGE) {
            throw new IllegalArgumentException("Range too large (max span " + MAX_RANGE + ")");
        }

        List<Long> primes = new ArrayList<>();
        long effectiveStart = Math.max(2L, start);
        for (long n = effectiveStart; n <= end; n++) {
            if (isPrime(n)) {
                primes.add(n);
            }
        }

        StringBuilder sb = new StringBuilder();
        sb.append("Primes in [").append(start).append(", ").append(end).append("]: ");
        sb.append("Count=").append(primes.size()).append(" | [");
        int limit = Math.min(primes.size(), DISPLAY_LIMIT);
        for (int i = 0; i < limit; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(primes.get(i));
        }
        if (primes.size() > DISPLAY_LIMIT) {
            sb.append(", ... (+").append(primes.size() - DISPLAY_LIMIT).append(" more)");
        }
        sb.append(']');
        return sb.toString();
    }

    public static boolean isPrime(long n) {
        if (n < 2) {
            return false;
        }
        if (n == 2 || n == 3) {
            return true;
        }
        if (n % 2 == 0 || n % 3 == 0) {
            return false;
        }
        for (long i = 5; i * i <= n; i += 6) {
            if (n % i == 0 || n % (i + 2) == 0) {
                return false;
            }
        }
        return true;
    }
}
