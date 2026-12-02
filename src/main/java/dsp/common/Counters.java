package dsp.common;

/** Hadoop counters shared between steps. */
public enum Counters {
    /** Total trigram instances after stop-word filtering (the N in the formula). */
    N_TOTAL,
    MALFORMED_INPUT_LINES,
    NON_POSITIVE_INPUT_LINES,
    STOP_WORD_INPUT_LINES
}
