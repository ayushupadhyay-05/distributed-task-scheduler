package tasks;

/**
 * Multiplies two compatible integer/decimal matrices.
 * Matrices are formatted with rows separated by ';' and values by ',' or whitespace.
 */
public class MatrixMultiplicationTask {

    public static String execute(String matrixAStr, String matrixBStr) {
        double[][] a = parseMatrix(matrixAStr, "Matrix A");
        double[][] b = parseMatrix(matrixBStr, "Matrix B");

        int rowsA = a.length;
        int colsA = a[0].length;
        int rowsB = b.length;
        int colsB = b[0].length;

        if (colsA != rowsB) {
            throw new IllegalArgumentException(String.format(
                    "Incompatible matrix dimensions: (%dx%d) cannot multiply (%dx%d)",
                    rowsA, colsA, rowsB, colsB));
        }

        double[][] product = new double[rowsA][colsB];
        for (int i = 0; i < rowsA; i++) {
            for (int k = 0; k < colsA; k++) {
                double aik = a[i][k];
                for (int j = 0; j < colsB; j++) {
                    product[i][j] += aik * b[k][j];
                }
            }
        }

        return formatMatrix(product);
    }

    public static double[][] parseMatrix(String raw, String label) {
        if (raw == null || raw.trim().isEmpty()) {
            throw new IllegalArgumentException(label + " cannot be empty");
        }
        String[] rowStrings = raw.trim().split(";");
        double[][] matrix = new double[rowStrings.length][];
        int expectedCols = -1;

        for (int r = 0; r < rowStrings.length; r++) {
            String rowTrimmed = rowStrings[r].trim();
            if (rowTrimmed.isEmpty()) {
                throw new IllegalArgumentException(label + " contains an empty row at index " + r);
            }
            String[] colTokens = rowTrimmed.split("[,\\s]+");
            if (expectedCols == -1) {
                expectedCols = colTokens.length;
            } else if (colTokens.length != expectedCols) {
                throw new IllegalArgumentException(label + " is ragged: row " + r
                        + " has " + colTokens.length + " columns, expected " + expectedCols);
            }
            matrix[r] = new double[expectedCols];
            for (int c = 0; c < expectedCols; c++) {
                try {
                    matrix[r][c] = Double.parseDouble(colTokens[c].trim());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("Invalid number in " + label + ": '" + colTokens[c] + "'");
                }
            }
        }
        return matrix;
    }

    private static String formatMatrix(double[][] matrix) {
        StringBuilder sb = new StringBuilder();
        sb.append("Product (").append(matrix.length).append('x').append(matrix[0].length).append("): ");
        for (int r = 0; r < matrix.length; r++) {
            if (r > 0) {
                sb.append(" ; ");
            }
            sb.append('[');
            for (int c = 0; c < matrix[r].length; c++) {
                if (c > 0) {
                    sb.append(", ");
                }
                double val = matrix[r][c];
                if (val == Math.rint(val) && Math.abs(val) < Long.MAX_VALUE) {
                    sb.append((long) val);
                } else {
                    sb.append(String.format("%.4f", val));
                }
            }
            sb.append(']');
        }
        return sb.toString();
    }
}
