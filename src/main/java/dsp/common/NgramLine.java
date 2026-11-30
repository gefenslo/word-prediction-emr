package dsp.common;

/**
 * One line of the Google Books n-gram dataset:
 *   "w1 w2 w3 \t year \t match_count \t page_count \t volume_count"
 * There is one line per trigram PER YEAR, so counts must be summed across years.
 */
public class NgramLine {
    public final String[] words;
    public final int year;
    public final long count;

    private NgramLine(String[] words, int year, long count) {
        this.words = words;
        this.year = year;
        this.count = count;
    }

    /** Returns null for malformed lines or lines that are not exactly 3 words. */
    public static NgramLine parse(String line) {
        String[] fields = line.split("\t");
        if (fields.length < 3) return null;
        String[] words = fields[0].trim().split(" ");
        if (words.length != 3) return null;
        try {
            return new NgramLine(words, Integer.parseInt(fields[1].trim()), Long.parseLong(fields[2].trim()));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public String trigram() {
        return words[0] + " " + words[1] + " " + words[2];
    }
}
