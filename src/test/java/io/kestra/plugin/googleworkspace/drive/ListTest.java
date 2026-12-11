package io.kestra.plugin.googleworkspace.drive;

import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIf;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.googleworkspace.UtilsTest;
import io.kestra.plugin.googleworkspace.drive.models.File;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;

@KestraTest
@DisabledIf(
    value = "io.kestra.plugin.googleworkspace.UtilsTest#credentialsMissing",
    disabledReason = "Disabled for CI/CD"
)
class ListTest {
    private static final String FOLDER = "application/vnd.google-apps.folder";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldListTheFilesOfAFolder() throws Exception {
        String parentId = create(UtilsTest.TEST_DRIVE_ID);
        try {
            String first = create(parentId);
            String second = create(parentId);

            List task = List.builder()
                .id(ListTest.class.getSimpleName())
                .type(List.class.getName())
                .query(Property.ofValue("'%s' in parents".formatted(parentId)))
                .build();

            List.Output run = task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of()));

            assertThat(run.getFiles().stream().map(File::getId).toList(), containsInAnyOrder(first, second));

            delete(first);
            delete(second);
        } finally {
            delete(parentId);
        }
    }

    private String create(String parentId) throws Exception {
        Create create = Create.builder()
            .id(ListTest.class.getSimpleName())
            .type(Create.class.getName())
            .name(Property.ofValue(IdUtils.create()))
            .parents(Property.ofValue(java.util.List.of(parentId)))
            .mimeType(Property.ofValue(FOLDER))
            .build();

        return create.run(TestsUtils.mockRunContext(runContextFactory, create, Map.of())).getFile().getId();
    }

    private void delete(String fileId) throws Exception {
        Delete delete = Delete.builder()
            .id(ListTest.class.getSimpleName())
            .type(Delete.class.getName())
            .fileId(Property.ofValue(fileId))
            .build();

        delete.run(TestsUtils.mockRunContext(runContextFactory, delete, Map.of()));
    }
}
