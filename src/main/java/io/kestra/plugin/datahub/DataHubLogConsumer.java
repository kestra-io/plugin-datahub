package io.kestra.plugin.datahub;

import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import io.kestra.core.models.tasks.runners.AbstractLogConsumer;
import io.kestra.core.models.tasks.runners.PluginUtilsService;
import io.kestra.core.runners.RunContext;

public class DataHubLogConsumer extends AbstractLogConsumer {
    // Kestra 2.0+ wraps beforeCommands with these lines to set their log level, they are not script output
    private static final Set<String> LOG_LEVEL_MARKERS = Set.of("##kestra:log:debug##", "##kestra:log:info##");

    private final RunContext runContext;
    private final AtomicInteger counter;

    public DataHubLogConsumer(RunContext runContext) {
        this.runContext = runContext;
        this.counter = new AtomicInteger(0);
    }

    @Override
    public void accept(String line, Boolean isStdErr) {
        if (LOG_LEVEL_MARKERS.contains(line)) {
            return;
        }

        if (line.contains("INFO")) {
            isStdErr = false;
        }

        Map<String, Object> outputs = PluginUtilsService.parseOut(line, runContext.logger(), runContext, isStdErr, null);
        if (outputs.isEmpty()) {
            super.outputs.put(String.valueOf(counter.incrementAndGet()), line);
        } else {
            super.outputs.putAll(outputs);
        }

        if (isStdErr) {
            this.stdErrCount.incrementAndGet();
        } else {
            this.stdOutCount.incrementAndGet();
        }
    }

    @Override
    public void accept(String line, Boolean isStdErr, Instant instant) {
        this.accept(line, isStdErr);
    }
}
