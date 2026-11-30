package dsp.common;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

/**
 * Stop-word list, loaded once per mapper in setup().
 * Memory assumption: the list is a few hundred words, so a HashSet fits easily.
 */
public class StopWords {
    /** Packed into the jar by Maven (see pom.xml), from resources/. */
    private static final String RESOURCE = "/eng-stopwords.txt";

    private final Set<String> words = new HashSet<>();

    /** Fails if the list is missing or empty, so a job never runs without filtering. */
    public static StopWords load() throws IOException {
        StopWords sw = new StopWords();
        try (InputStream in = StopWords.class.getResourceAsStream(RESOURCE)) {
            if (in == null) throw new IOException("Stop-word list not found in the jar: " + RESOURCE);
            BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            String line;
            while ((line = r.readLine()) != null) {
                line = line.trim().toLowerCase();
                if (!line.isEmpty() && !line.startsWith("#")) sw.words.add(line);
            }
        }
        if (sw.words.isEmpty()) throw new IOException("Stop-word list is empty: " + RESOURCE);
        return sw;
    }

    /** True if any of the words is a stop word. */
    public boolean containsAny(String[] ngram) {
        for (String w : ngram) {
            if (words.contains(w.toLowerCase())) return true;
        }
        return false;
    }
}
