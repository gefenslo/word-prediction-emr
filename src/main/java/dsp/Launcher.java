package dsp;

import com.amazonaws.auth.profile.ProfileCredentialsProvider;
import com.amazonaws.regions.Regions;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.*;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/**
 * Runs on YOUR computer: starts an EMR cluster that runs Steps 1-4 in order, then shuts down.
 * Owner: Partner A
 *
 * Usage: Launcher <pairs|stripes|count-benchmark> <bucket> [options]
 * Defaults to --dry-run: prints the plan without creating an AWS client or cluster.
 * AWS keys come from ~/.aws/credentials (never commit them).
 *
 * Step 1 saves _N_TOTAL. ProbabilityStep reads it and passes N to Step 3.
 */
public class Launcher {

    static final String CORPUS = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data";

    public static void main(String[] args) {
        if (args.length < 2 || (!"pairs".equals(args[0]) && !"stripes".equals(args[0])
                && !"count-benchmark".equals(args[0]))) {
            throw new IllegalArgumentException("Usage: Launcher <pairs|stripes|count-benchmark> "
                    + "<s3://bucket> [--dry-run|--submit] [--input <path>] "
                    + "[--input-format text|sequence] [--subnet-id <id>] [--instance-type <type>] "
                    + "[--instance-count <n>=2, including the master] [--reducers <n>] "
                    + "[--no-combiner|--no-local-aggregation] "
                    + "[--sample-records <positive-long> --sample-splits <positive-int>]");
        }
        String style = args[0];
        String bucket = args[1].replaceAll("/+$", "");
        if (!bucket.matches("s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")) {
            throw new IllegalArgumentException("Expected s3://bucket-name without a directory");
        }
        boolean submit = false;
        String action = null;
        String input = CORPUS;
        boolean inputSpecified = false;
        String inputFormat = "sequence";
        String subnet = null;
        String instanceType = "m4.large";
        int instanceCount = 2;          // 1 master + (n - 1) core nodes
        Integer reducers = null;        // null: keep each step's own default
        Long sampleRecords = null;
        Integer sampleSplits = null;
        boolean combiner = true;        // --no-combiner switches the combiners of Steps 1-2 off
        boolean inMapperCombining = true;
        for (int i = 2; i < args.length; i++) {
            if ("--submit".equals(args[i]) || "--dry-run".equals(args[i])) {
                if (action != null && !action.equals(args[i])) {
                    throw new IllegalArgumentException("Choose only one of --dry-run and --submit");
                }
                action = args[i];
                submit = "--submit".equals(action);
            }
            else if ("--input".equals(args[i]) && i + 1 < args.length) {
                input = args[++i];
                inputSpecified = true;
            }
            else if ("--no-combiner".equals(args[i])) combiner = false;
            else if ("--no-local-aggregation".equals(args[i])) {
                combiner = false;
                inMapperCombining = false;
            }
            else if ("--input-format".equals(args[i]) && i + 1 < args.length) inputFormat = args[++i];
            else if ("--subnet-id".equals(args[i]) && i + 1 < args.length) subnet = args[++i];
            else if ("--instance-type".equals(args[i]) && i + 1 < args.length) instanceType = args[++i];
            else if ("--instance-count".equals(args[i]) && i + 1 < args.length)
                instanceCount = Integer.parseInt(args[++i]);
            else if ("--reducers".equals(args[i]) && i + 1 < args.length)
                reducers = Integer.valueOf(args[++i]);
            else if ("--sample-records".equals(args[i]) && i + 1 < args.length)
                sampleRecords = Long.valueOf(args[++i]);
            else if ("--sample-splits".equals(args[i]) && i + 1 < args.length)
                sampleSplits = Integer.valueOf(args[++i]);
            else throw new IllegalArgumentException("Unknown or incomplete option: " + args[i]);
        }
        if ((sampleRecords == null) != (sampleSplits == null)
                || (sampleRecords != null && (sampleRecords <= 0 || sampleSplits <= 0))) {
            throw new IllegalArgumentException("Provide both --sample-records and --sample-splits with positive values");
        }
        if (instanceCount < 2) {
            throw new IllegalArgumentException("--instance-count must be at least 2 (master + one core node)");
        }
        if (reducers != null && reducers < 1) {
            throw new IllegalArgumentException("--reducers must be at least 1");
        }
        boolean benchmark = "count-benchmark".equals(style);
        if (benchmark && reducers != null) {
            throw new IllegalArgumentException("count-benchmark fixes the reducer count at 1; omit --reducers");
        }
        if (benchmark && !inputSpecified) {
            throw new IllegalArgumentException("count-benchmark requires an explicit --input");
        }
        if (!"text".equals(inputFormat) && !"sequence".equals(inputFormat)) {
            throw new IllegalArgumentException("--input-format must be text or sequence");
        }
        if (input.startsWith("--") || (subnet != null && !subnet.matches("subnet-[0-9a-f]+"))) {
            throw new IllegalArgumentException("Invalid input path or subnet ID");
        }
        if (!instanceType.matches("[a-z][a-z0-9-]*\\.[a-z0-9]+")) {
            throw new IllegalArgumentException("Invalid instance type");
        }
        if (submit && !input.startsWith("s3://")) {
            throw new IllegalArgumentException("EMR submission requires an S3 input path");
        }
        String jar = bucket + "/jars/dsp-ass2-1.0.jar";
        String runId = UUID.randomUUID().toString();
        String out = bucket + "/output/" + style + "/" + runId;
        String pkg = "dsp." + style + ".";

        List<StepConfig> steps = new ArrayList<>();
        if (benchmark) {
            for (String implementation : new String[] {"pairs", "stripes"}) {
                for (boolean combine : new boolean[] {false, true}) {
                    String name = implementation + "-" + (combine ? "with" : "without") + "-combiner";
                    steps.add(step(name, jar, "dsp." + implementation + ".Step1Count",
                            "-Dinput.format=" + inputFormat, "-Duse.combiner=" + combine,
                            "-Dsplit.seed=0", "-Dmapreduce.job.reduces=1", input, out + "/" + name));
                }
            }
        } else {
            steps.add(step("step1-count", jar, pkg + "Step1Count",
                    "-Dinput.format=" + inputFormat, input, out + "/step1"));
            steps.add(step("step2-rtable", jar, pkg + "Step2RTable", out + "/step1", out + "/step2"));
            steps.add(step("step3-probability", jar, "dsp.ProbabilityStep", style,
                    out + "/step1", out + "/step2", out + "/step3"));
            steps.add(step("step4-sort", jar, "dsp.sort.Step4Sort", out + "/step3", out + "/final"));
        }

        if (sampleRecords != null) {
            for (StepConfig config : steps) {
                HadoopJarStepConfig command = config.getHadoopJarStep();
                if (command.getMainClass().endsWith(".Step1Count")) {
                    List<String> boundedArgs = new ArrayList<>(Arrays.asList(
                            "-Dsample.record.limit=" + sampleRecords,
                            "-Dsample.split.limit=" + sampleSplits));
                    boundedArgs.addAll(command.getArgs());
                    command.setArgs(boundedArgs);
                }
            }
        }

        if (!combiner) {
            if (benchmark) {
                throw new IllegalArgumentException("count-benchmark already runs Step 1 with and without combiner; "
                        + "omit --no-combiner and --no-local-aggregation");
            }
            for (StepConfig config : steps) {
                HadoopJarStepConfig command = config.getHadoopJarStep();
                String main = command.getMainClass();
                // Only Steps 1 and 2 have a combiner (Step 3 and Step 4 have none).
                if (main.endsWith(".Step1Count") || main.endsWith(".Step2RTable")) {
                    List<String> withoutCombiner = new ArrayList<>();
                    withoutCombiner.add("-Duse.combiner=false");
                    withoutCombiner.addAll(command.getArgs());
                    command.setArgs(withoutCombiner);
                }
            }
        }

        if (!inMapperCombining) {
            for (StepConfig config : steps) {
                HadoopJarStepConfig command = config.getHadoopJarStep();
                if (command.getMainClass().equals("dsp.stripes.Step2RTable")) {
                    List<String> arguments = new ArrayList<>();
                    arguments.add("-Duse.inmapper.combining=false");
                    arguments.addAll(command.getArgs());
                    command.setArgs(arguments);
                }
            }
        }

        if (reducers != null) {
            for (StepConfig config : steps) {
                HadoopJarStepConfig command = config.getHadoopJarStep();
                // Step 4 reads its own option; Steps 1-3 use Hadoop's generic one.
                String option = command.getMainClass().endsWith(".Step4Sort")
                        ? "-Dsort.reducers=" + reducers : "-Dmapreduce.job.reduces=" + reducers;
                List<String> withReducers = new ArrayList<>();
                withReducers.add(option);
                withReducers.addAll(command.getArgs());
                command.setArgs(withReducers);
            }
        }

        JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                .withInstanceCount(instanceCount)     // default 2: every run costs money
                .withMasterInstanceType(instanceType)
                .withSlaveInstanceType(instanceType)
                .withKeepJobFlowAliveWhenNoSteps(false)
                .withTerminationProtected(false);
        if (subnet == null) instances.withPlacement(new PlacementType("us-east-1a"));
        else instances.withEc2SubnetId(subnet);

        RunJobFlowRequest request = new RunJobFlowRequest()
                .withName("dsp-ass2-" + style)
                .withReleaseLabel("emr-5.36.2")       // Hadoop 2.10, Java 8
                .withApplications(new Application().withName("Hadoop"))
                .withInstances(instances)
                .withStepConcurrencyLevel(1)
                .withSteps(steps)
                .withLogUri(bucket + "/logs/" + runId)
                .withServiceRole("EMR_DefaultRole")
                .withJobFlowRole("EMR_EC2_DefaultRole");

        if (!submit) {
            System.out.println("DRY_RUN=true");
            System.out.println("OUTPUT_ROOT=" + out);
            System.out.println("LOG_ROOT=" + bucket + "/logs/" + runId);
            System.out.println("SAMPLE_RECORDS_PER_SPLIT=" + (sampleRecords == null ? "unlimited" : sampleRecords));
            System.out.println("SAMPLE_SPLITS=" + (sampleSplits == null ? "unlimited" : sampleSplits));
            System.out.println("RELEASE=" + request.getReleaseLabel());
            System.out.println("INSTANCE_COUNT=" + request.getInstances().getInstanceCount());
            System.out.println("INSTANCE_TYPE=" + request.getInstances().getMasterInstanceType());
            System.out.println("REDUCERS=" + (reducers == null ? "step defaults" : reducers));
            System.out.println("COMBINER=" + (combiner ? "on" : "off (Steps 1-2)"));
            System.out.println("STRIPES_STEP2_IN_MAPPER_COMBINING=" + (inMapperCombining ? "on" : "off"));
            System.out.println("SUBNET=" + (subnet == null ? "default subnet in us-east-1a" : subnet));
            System.out.println("KEEP_ALIVE=" + request.getInstances().getKeepJobFlowAliveWhenNoSteps());
            System.out.println("TERMINATION_PROTECTED=" + request.getInstances().getTerminationProtected());
            System.out.println("STEP_CONCURRENCY=" + request.getStepConcurrencyLevel());
            System.out.println("SERVICE_ROLE=" + request.getServiceRole());
            System.out.println("INSTANCE_PROFILE=" + request.getJobFlowRole());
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
        System.out.println("OUTPUT_ROOT=" + out);
        System.out.println("LOG_ROOT=" + bucket + "/logs/" + runId);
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
