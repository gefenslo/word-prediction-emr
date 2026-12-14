package dsp;

import dsp.common.CountMetadata;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.util.GenericOptionsParser;

import java.lang.reflect.InvocationTargetException;
import java.util.Arrays;

/** Reads Step 1 metadata and supplies Step 3's existing fourth positional argument. */
public class ProbabilityStep {
    public static void main(String[] args) throws Exception {
        Configuration conf = new Configuration();
        String[] paths = new GenericOptionsParser(conf, args).getRemainingArgs();
        boolean dryRun = paths.length == 5 && "--dry-run".equals(paths[4]);
        if ((paths.length != 4 && !dryRun)
                || (!"pairs".equals(paths[0]) && !"stripes".equals(paths[0]))) {
            throw new IllegalArgumentException("Usage: ProbabilityStep <pairs|stripes> "
                    + "<step1-dir> <step2-dir> <output-dir> [--dry-run]");
        }
        long total = CountMetadata.read(conf, paths[1]);
        if (total == 0) throw new IllegalArgumentException("Cannot estimate probabilities with N=0");
        String mainClass = "dsp." + paths[0] + ".Step3Probability";
        // Step 3 builds its own Configuration, so hand it the -Dname=value options we received.
        java.util.List<String> forwarded = new java.util.ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if ("-D".equals(arg) && i + 1 < args.length) {
                forwarded.add("-D" + args[++i]);
            } else if (arg.startsWith("-D")) {
                forwarded.add(arg);
            }
        }
        forwarded.addAll(Arrays.asList(paths[1], paths[2], paths[3], Long.toString(total)));
        String[] stepArgs = forwarded.toArray(new String[0]);
        System.out.println("N_TOTAL=" + total);
        if (dryRun) {
            System.out.println("STEP3_CLASS=" + mainClass);
            System.out.println("STEP3_ARGUMENTS=" + Arrays.toString(stepArgs));
            return;
        }
        // Stage 3 owns its Hadoop configuration, exactly as when its main is called directly.
        // Its main may call System.exit; this wrapper is a standalone EMR step process.
        try {
            Class.forName(mainClass).getMethod("main", String[].class)
                    .invoke(null, (Object) stepArgs);
        } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof Exception) throw (Exception) cause;
            if (cause instanceof Error) throw (Error) cause;
            throw e;
        }
    }
}
