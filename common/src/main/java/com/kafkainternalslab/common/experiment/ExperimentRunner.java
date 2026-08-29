package com.kafkainternalslab.common.experiment;

import com.kafkainternalslab.common.logging.StructuredLogger;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * Runs experiment scripts from the {@code experiments/} directory.
 */
public final class ExperimentRunner {

    private static final StructuredLogger LOG = StructuredLogger.get(ExperimentRunner.class);

    private ExperimentRunner() {
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.err.println("Usage: ExperimentRunner <experiment-name>");
            System.exit(1);
        }

        String name = args[0];
        Path experimentDir = Path.of("experiments", name);
        Path runScript = experimentDir.resolve("run.sh");

        if (!Files.isDirectory(experimentDir) || !Files.exists(runScript)) {
            System.err.println("Experiment not found: " + experimentDir);
            System.exit(1);
        }

        LOG.info("Starting experiment", Map.of("name", name, "dir", experimentDir));

        ProcessBuilder builder = new ProcessBuilder("bash", runScript.toString());
        builder.directory(experimentDir.toFile());
        builder.inheritIO();

        int exitCode = builder.start().waitFor();
        if (exitCode != 0) {
            LOG.error("Experiment failed", Map.of("name", name, "exitCode", exitCode), null);
            System.exit(exitCode);
        }

        LOG.info("Experiment completed", Map.of("name", name));
    }
}
