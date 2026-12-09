package io.kestra.plugin.googleworkspace.drive;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@KestraTest
@DisabledIf(
    value = "io.kestra.plugin.googleworkspace.UtilsTest#credentialsMissing",
    disabledReason = "Disabled for CI/CD"
)
class ListTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void run() throws Exception {
        List task = List.builder()
            .id(ListTest.class.getSimpleName())
            .type(List.class.getName())
            .query(Property.ofValue("'1YgHpphjepA8gAme1J04ftxVf7j80XABU' in parents"))
            .build();

        List.Output run = task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of()));

        assertThat(run.getFiles().size(), is(151));
    }
}
