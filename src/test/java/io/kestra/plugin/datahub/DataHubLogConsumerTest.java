package io.kestra.plugin.datahub;

import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@KestraTest
class DataHubLogConsumerTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void logLevelMarkersAreNotKeptAsOutput() {
        var consumer = new DataHubLogConsumer(runContextFactory.of());

        consumer.accept("##kestra:log:debug##", false);
        consumer.accept("step 1 done", false);
        consumer.accept("##kestra:log:info##", false);

        assertThat(consumer.getOutputs(), is(Map.of("1", "step 1 done")));
        assertThat(consumer.getStdOutCount(), is(1));
    }
}
