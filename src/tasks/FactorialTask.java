package tasks;

import java.math.BigInteger;

/**
 * Computes the factorial of a non-negative integer using BigInteger.
 */
public class FactorialTask {

    private static final int MAX_N = 20_000;

    public static String execute(int n) {
        if (n < 0) {
            throw new IllegalArgumentException("Factorial is undefined for negative numbers: " + n);
        }
        if (n > MAX_N) {
            throw new IllegalArgumentException("Input too large (max " + MAX_N + "): " + n);
        }

        BigInteger result = BigInteger.ONE;
        for (int i = 2; i <= n; i++) {
            result = result.multiply(BigInteger.valueOf(i));
        }
        return n + "! = " + result;
    }
}
