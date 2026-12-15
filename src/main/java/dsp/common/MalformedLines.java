package dsp.common;

import org.apache.hadoop.mapreduce.TaskInputOutputContext;

/**
 * Counts input lines that NgramLine.parse rejects, by reason, and prints the first few of them
 * to the task's stderr so we can see what they are. It re-checks the same three conditions as
 * NgramLine.parse and changes no results: the line is dropped either way.
 */
public class MalformedLines {
    private static final int MAX_EXAMPLES_PER_TASK = 20;
    private static final int MAX_EXAMPLE_LENGTH = 300;

    private int logged;

    /** Why NgramLine.parse returns null for this line (mirrors its checks, in the same order). */
    public static Counters reason(String line) {
        String[] fields = line.split("\t");
        if (fields.length < 3) return Counters.MALFORMED_FEW_FIELDS;
        String[] words = fields[0].trim().split(" ");
        if (words.length != 3) return Counters.MALFORMED_WORD_COUNT;
        return Counters.MALFORMED_NUMBER;
    }

    public void record(TaskInputOutputContext<?, ?, ?, ?> context, String rawLine) {
        Counters reason = reason(rawLine);
        context.getCounter(Counters.MALFORMED_INPUT_LINES).increment(1);
        context.getCounter(reason).increment(1);
        if (logged < MAX_EXAMPLES_PER_TASK) {
            logged++;
            String shown = rawLine.length() > MAX_EXAMPLE_LENGTH
                    ? rawLine.substring(0, MAX_EXAMPLE_LENGTH) + "..." : rawLine;
            System.err.println("MALFORMED_EXAMPLE " + reason + ": "
                    + shown.replace("\t", "\\t").replace("\r", "\\r"));
        }
    }
}
