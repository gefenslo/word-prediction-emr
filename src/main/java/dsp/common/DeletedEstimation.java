package dsp.common;

import java.io.IOException;

/**
 * The deleted-estimation formula and the 4-number record shared by Steps 2 and 3.
 *
 *   P = (T01_r + T10_r) / (N * (N0_r + N1_r))
 *
 * r is a trigram's total count over both parts (r0 + r1); N is the total number of
 * trigram instances over both parts. A table row is the tab-separated record
 * "N0 \t T01 \t N1 \t T10". Keeping the formula in one place gives pairs and stripes
 * identical results.
 */
public final class DeletedEstimation {
    /** Positions inside a table row. */
    public static final int N0 = 0, T01 = 1, N1 = 2, T10 = 3;

    private DeletedEstimation() {}

    /** False when N0_r + N1_r == 0, i.e. the 0/0 case that is skipped. */
    public static boolean defined(long n0, long n1) {
        return Math.addExact(n0, n1) > 0;
    }

    /** Callers must check defined(n0, n1) first. */
    public static double probability(long totalN, long n0, long t01, long n1, long t10) {
        if (totalN <= 0) throw new IllegalArgumentException("N must be positive: " + totalN);
        if (!defined(n0, n1)) throw new IllegalArgumentException("N0_r + N1_r is zero");
        double numerator = (double) Math.addExact(t01, t10);
        double denominator = (double) totalN * (double) Math.addExact(n0, n1);
        double p = numerator / denominator;
        // Step 4 rejects anything outside [0, 1], so fail here with a clearer message.
        if (Double.isNaN(p) || p < 0 || p > 1) {
            throw new IllegalStateException("Probability out of range: " + p);
        }
        return p;
    }

    /** Parses "N0 \t T01 \t N1 \t T10" into four numbers. */
    public static long[] parseRow(String text) throws IOException {
        String[] fields = text.split("\t", -1);
        if (fields.length != 4) throw new IOException("Expected 4 numbers: " + text);
        long[] row = new long[4];
        try {
            for (int i = 0; i < 4; i++) {
                row[i] = Long.parseLong(fields[i].trim());
                if (row[i] < 0) throw new NumberFormatException("negative");
            }
        } catch (NumberFormatException e) {
            throw new IOException("Invalid N/T record: " + text, e);
        }
        return row;
    }

    public static String formatRow(long[] row) {
        return row[N0] + "\t" + row[T01] + "\t" + row[N1] + "\t" + row[T10];
    }

    /** Adds 'more' into 'total' (both 4 numbers), failing on overflow. */
    public static void addInto(long[] total, long[] more) {
        for (int i = 0; i < 4; i++) total[i] = Math.addExact(total[i], more[i]);
    }
}
