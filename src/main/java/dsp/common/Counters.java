package dsp.common;

/** Hadoop counters shared between steps. */
public enum Counters {
    /** Total trigram instances after stop-word filtering (the N in the formula). */
    N_TOTAL,
    MALFORMED_INPUT_LINES,
    /** The three reasons NgramLine.parse rejects a line; they add up to MALFORMED_INPUT_LINES. */
    MALFORMED_FEW_FIELDS,
    MALFORMED_WORD_COUNT,
    MALFORMED_NUMBER,
    NON_POSITIVE_INPUT_LINES,
    STOP_WORD_INPUT_LINES,
    /** Step 2/3 input lines that do not have the agreed format. */
    MALFORMED_STEP_INPUT_LINES,
    /** Step 3: trigrams skipped because N0_r + N1_r is 0 (0/0), as Meni said to ignore. */
    SKIPPED_ZERO_DENOMINATOR
}
