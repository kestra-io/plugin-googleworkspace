package io.kestra.plugin.googleworkspace;

import java.util.List;

import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.googleworkspace.drive.Create;

public class UtilsTest {
    // Shared Drive the unit-test service account can write to; a service account has no Drive storage of its own
    public static final String TEST_DRIVE_ID = "0AALQAOkh2eDjUk9PVA";

    // Only the CI login sets it, so fork PRs and a developer's own gcloud login, which cannot reach the unit-test Drive, skip these tests
    public static boolean credentialsMissing() {
        return System.getenv("GOOGLE_APPLICATION_CREDENTIALS") == null;
    }

    public static String createSpreadsheet(RunContext runContext, String title) throws Exception {
        var create = Create.builder()
            .id("create-spreadsheet")
            .type(Create.class.getName())
            .name(Property.ofValue(title))
            .parents(Property.ofValue(List.of(TEST_DRIVE_ID)))
            .mimeType(Property.ofValue("application/vnd.google-apps.spreadsheet"))
            .build();

        return create.run(runContext).getFile().getId();
    }
}
