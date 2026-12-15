package dsp.tools;

import dsp.common.Counters;
import dsp.common.MalformedLines;
import dsp.common.NgramLine;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.util.GenericOptionsParser;

import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Diagnostic tool (not part of the pipeline): reads evenly spaced splits of the corpus in a single
 * JVM, finds the lines NgramLine.parse rejects, and prints counts, a histogram of the number of
 * words in the first column, and a few examples per word count. Everything goes to stdout, which
 * EMR uploads for a step (task stderr is not uploaded).
 *
 * Usage: MalformedSampler [-Dinput.format=text] <input> <splits> <records-per-split> <examples-per-bucket>
 */
public class MalformedSampler {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] a = new GenericOptionsParser(conf, args).getRemainingArgs();
        if (a.length != 4) {
            System.err.println("Usage: MalformedSampler [-Dinput.format=text] <input> <splits> <records-per-split> <examples-per-bucket>");
            System.exit(2);
            return;
        }
        int wantedSplits = Integer.parseInt(a[1]);
        long recordsPerSplit = Long.parseLong(a[2]);
        int examplesPerBucket = Integer.parseInt(a[3]);

        Job job = Job.getInstance(conf, "malformed-sampler");
        FileInputFormat.addInputPath(job, new Path(a[0]));
        InputFormat<LongWritable, Text> format = "text".equals(conf.get("input.format"))
                ? new TextInputFormat() : new SequenceFileInputFormat<LongWritable, Text>();
        List<InputSplit> splits = format.getSplits(job);
        int selected = Math.min(wantedSplits, splits.size());
        System.out.println("SPLITS_IN_INPUT=" + splits.size() + " SELECTED=" + selected);

        long total = 0;
        long malformed = 0;
        Map<Counters, Long> byReason = new EnumMap<>(Counters.class);
        Map<Integer, Long> byWordCount = new TreeMap<>();
        Map<Integer, Integer> shown = new TreeMap<>();
        long withEmptyToken = 0;

        for (int i = 0; i < selected; i++) {
            int index = selected == 1 ? 0 : (int) ((long) i * (splits.size() - 1) / (selected - 1));
            TaskAttemptContext context = new TaskAttemptContextImpl(job.getConfiguration(), new TaskAttemptID());
            long inSplit = 0;
            long badInSplit = 0;
            try (RecordReader<LongWritable, Text> reader = format.createRecordReader(splits.get(index), context)) {
                reader.initialize(splits.get(index), context);
                while (inSplit < recordsPerSplit && reader.nextKeyValue()) {
                    inSplit++;
                    String line = reader.getCurrentValue().toString();
                    if (NgramLine.parse(line) != null) continue;
                    badInSplit++;
                    Counters reason = MalformedLines.reason(line);
                    byReason.merge(reason, 1L, Long::sum);
                    String[] fields = line.split("\t");
                    int words = fields.length == 0 ? 0 : fields[0].trim().split(" ").length;
                    if (reason == Counters.MALFORMED_WORD_COUNT) {
                        byWordCount.merge(words, 1L, Long::sum);
                        if (fields[0].trim().contains("  ")) withEmptyToken++;
                    }
                    int bucket = reason == Counters.MALFORMED_WORD_COUNT ? words : -1;
                    if (shown.merge(bucket, 1, Integer::sum) <= examplesPerBucket) {
                        System.out.println("EXAMPLE split=" + index + " reason=" + reason + " words=" + words
                                + " : " + escape(line));
                    }
                }
            }
            total += inSplit;
            malformed += badInSplit;
            System.out.println("SPLIT " + index + ": records=" + inSplit + " malformed=" + badInSplit);
        }
        System.out.println("TOTAL_RECORDS=" + total + " MALFORMED=" + malformed
                + String.format(" (%.1f%%)", total == 0 ? 0.0 : 100.0 * malformed / total));
        for (Map.Entry<Counters, Long> e : byReason.entrySet()) {
            System.out.println("REASON " + e.getKey() + " = " + e.getValue());
        }
        for (Map.Entry<Integer, Long> e : byWordCount.entrySet()) {
            System.out.println("WORDS_IN_FIRST_COLUMN " + e.getKey() + " = " + e.getValue());
        }
        System.out.println("WORD_COUNT_LINES_WITH_DOUBLE_SPACE=" + withEmptyToken);
    }

    /** Makes tabs and every non-printable or non-ASCII character visible. */
    private static String escape(String line) {
        String shown = line.length() > 300 ? line.substring(0, 300) + "..." : line;
        StringBuilder sb = new StringBuilder();
        for (char c : shown.toCharArray()) {
            if (c == '\t') sb.append("\\t");
            else if (c >= 32 && c < 127) sb.append(c);
            else sb.append(String.format("\\u%04x", (int) c));
        }
        return sb.toString();
    }
}
