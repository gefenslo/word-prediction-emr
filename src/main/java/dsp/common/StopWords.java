package dsp.common;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

/**
 * Stop-word list, loaded once per mapper in setup().
 * Memory assumption: the list is a few hundred words, so a HashSet fits easily.
 */
public class StopWords {
    public static final String CONF_KEY = "stopwords.path";

    private final Set<String> words = new HashSet<>();

    public static StopWords load(Configuration conf) throws IOException {
        StopWords sw = new StopWords();
        String path = conf.get(CONF_KEY);
        if (path == null) return sw; // no list given: filter nothing
        Path p = new Path(path);
        FileSystem fs = p.getFileSystem(conf);
        try (BufferedReader r = new BufferedReader(new InputStreamReader(fs.open(p), StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                line = line.trim().toLowerCase();
                if (!line.isEmpty() && !line.startsWith("#")) sw.words.add(line);
            }
        }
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
