package tasks;

import java.util.Arrays;

/**
 * Sorts an array of integers in ascending order.
 */
public class SortingTask {

    public static String execute(String numbersInput) {
        if (numbersInput == null || numbersInput.trim().isEmpty()) {
            throw new IllegalArgumentException("Input array cannot be empty");
        }

        String[] tokens = numbersInput.trim().split("[,\\s]+");
        int[] values = new int[tokens.length];
        for (int i = 0; i < tokens.length; i++) {
            try {
                values[i] = Integer.parseInt(tokens[i].trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid integer in input: '" + tokens[i] + "'");
            }
        }

        Arrays.sort(values);
        return "Sorted (" + values.length + " elements): " + Arrays.toString(values);
    }
}
