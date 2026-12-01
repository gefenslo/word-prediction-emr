package dsp;

import com.amazonaws.auth.profile.ProfileCredentialsProvider;
import com.amazonaws.regions.Regions;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.*;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Runs on YOUR computer: starts an EMR cluster that runs Steps 1-4 in order, then shuts down.
 * Owner: Partner A
 *
 * Usage: Launcher <pairs|stripes> <bucket> [--dry-run|--submit] [--input <path>]
 * Defaults to --dry-run: prints the plan without creating an AWS client or cluster.
 * AWS keys come from ~/.aws/credentials (never commit them).
 *
 * Step 1 saves _N_TOTAL. ProbabilityStep reads it and passes N to Step 3.
 */
public class Launcher {

    static final String CORPUS = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data";

    public static void main(String[] args) {
        if (args.length < 2 || (!"pairs".equals(args[0]) && !"stripes".equals(args[0]))) {
            throw new IllegalArgumentException("Usage: Launcher <pairs|stripes> <s3://bucket> "
                    + "[--dry-run|--submit] [--input <path>]");
        }
        String style = args[0];
        String bucket = args[1].replaceAll("/+$", "");
        if (!bucket.matches("s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")) {
            throw new IllegalArgumentException("Expected s3://bucket-name without a directory");
        }
        boolean submit = false;
        String input = CORPUS;
        for (int i = 2; i < args.length; i++) {
            if ("--submit".equals(args[i])) submit = true;
            else if ("--dry-run".equals(args[i])) submit = false;
            else if ("--input".equals(args[i]) && i + 1 < args.length) input = args[++i];
            else throw new IllegalArgumentException("Unknown or incomplete option: " + args[i]);
        }
        String jar = bucket + "/jars/dsp-ass2-1.0.jar";
        String runId = UUID.randomUUID().toString();
        String out = bucket + "/output/" + style + "/" + runId;
        String pkg = "dsp." + style + ".";

        List<StepConfig> steps = new ArrayList<>();
        steps.add(step("step1-count", jar, pkg + "Step1Count", input, out + "/step1"));
        steps.add(step("step2-rtable", jar, pkg + "Step2RTable", out + "/step1", out + "/step2"));
        steps.add(step("step3-probability", jar, "dsp.ProbabilityStep", style,
                out + "/step1", out + "/step2", out + "/step3"));
        steps.add(step("step4-sort", jar, "dsp.sort.Step4Sort", out + "/step3", out + "/final"));

        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                .withInstanceCount(2)                 // start small: every run costs money
                .withMasterInstanceType("m4.large")
                .withSlaveInstanceType("m4.large")
                .withKeepJobFlowAliveWhenNoSteps(false)
                .withPlacement(new PlacementType("us-east-1a"));

        RunJobFlowRequest request = new RunJobFlowRequest()
                .withName("dsp-ass2-" + style)
                .withReleaseLabel("emr-5.36.2")       // Hadoop 2.10, Java 8
                .withInstances(instances)
                .withSteps(steps)
                .withLogUri(bucket + "/logs/" + runId)
                .withServiceRole("EMR_DefaultRole")
                .withJobFlowRole("EMR_EC2_DefaultRole");

        if (!submit) {
            System.out.println("DRY_RUN=true");
            System.out.println("OUTPUT_ROOT=" + out);
            for (StepConfig config : steps) {
                HadoopJarStepConfig command = config.getHadoopJarStep();
                System.out.println(config.getName() + "\t" + command.getMainClass()
                        + "\t" + command.getArgs());
            }
            return;
        }
        AmazonElasticMapReduce emr = AmazonElasticMapReduceClientBuilder.standard()
                .withCredentials(new ProfileCredentialsProvider())
                .withRegion(Regions.US_EAST_1)
                .build();
        RunJobFlowResult result = emr.runJobFlow(request);
        System.out.println("Started job flow: " + result.getJobFlowId());
    }

    private static StepConfig step(String name, String jar, String mainClass, String... args) {
        HadoopJarStepConfig hadoopJar = new HadoopJarStepConfig()
                .withJar(jar)
                .withMainClass(mainClass)
                .withArgs(args);
        return new StepConfig()
                .withName(name)
                .withHadoopJarStep(hadoopJar)
                .withActionOnFailure("TERMINATE_JOB_FLOW");
    }
}
