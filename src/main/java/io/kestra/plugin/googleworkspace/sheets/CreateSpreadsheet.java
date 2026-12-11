package io.kestra.plugin.googleworkspace.sheets;

import java.util.List;

import org.slf4j.Logger;

import com.google.api.services.drive.Drive;
import com.google.api.services.drive.DriveScopes;
import com.google.api.services.drive.model.File;
import com.google.api.services.sheets.v4.Sheets;
import com.google.api.services.sheets.v4.model.Spreadsheet;
import com.google.api.services.sheets.v4.model.SpreadsheetProperties;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.plugin.googleworkspace.GoogleHttpTransports;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Create a Google Spreadsheet",
    description = "Creates a new spreadsheet using a service account; returns its ID and URL"
)
@Plugin(
    examples = {
        @Example(
            title = "Create a spreadsheet in Google Workspace",
            full = true,
            code = """
                         id: googleworkspace_sheets_create
                         namespace: company.team

                         inputs:
                           - id: serviceAccount
                             type: STRING

                         tasks:
                           - id: create_spreadsheet
                             type: io.kestra.plugin.googleworkspace.sheets.CreateSpreadsheet
                             serviceAccount: "{{ inputs.serviceAccount }}"
                """
        )
    }
)
public class CreateSpreadsheet extends AbstractSheet implements RunnableTask<CreateSpreadsheet.Output> {

    @Schema(
        title = "Spreadsheet title",
        description = "Title to assign to the new spreadsheet"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> title;

    @Schema(
        title = "Destination folders",
        description = "Folder or Shared Drive IDs to create the spreadsheet in, through the Drive API. A service account has no Drive storage of its own, so it can only create a spreadsheet in a folder or Shared Drive it can write to."
    )
    @PluginProperty(group = "advanced")
    private Property<List<String>> parents;

    @Override
    public Output run(RunContext runContext) throws Exception {
        Sheets service = this.connection(runContext);
        try {
            Logger logger = runContext.logger();
            String rTitle = runContext.render(this.title).as(String.class).orElseThrow();
            List<String> rParents = runContext.render(this.parents).asList(String.class);

            if (!rParents.isEmpty()) {
                var transport = service.getRequestFactory().getTransport();
                var driveCredentials = this.credentials(runContext, transport, Property.ofValue(List.of(DriveScopes.DRIVE)));
                var drive = new Drive.Builder(transport, JSON_FACTORY, driveCredentials)
                    .setApplicationName("Kestra")
                    .build();

                File file = drive.files()
                    .create(new File()
                        .setName(rTitle)
                        .setMimeType("application/vnd.google-apps.spreadsheet")
                        .setParents(rParents))
                    .setSupportsAllDrives(true)
                    .setFields("id, webViewLink")
                    .execute();

                logger.debug("Created spreadsheet '{}' in {}", file.getId(), rParents);

                return Output.builder()
                    .spreadsheetId(file.getId())
                    .spreadsheetUrl(file.getWebViewLink())
                    .build();
            }

            SpreadsheetProperties properties = new SpreadsheetProperties()
                .setTitle(rTitle);

            Spreadsheet spreadsheet = new Spreadsheet()
                .setProperties(properties);

            Spreadsheet response = service
                .spreadsheets()
                .create(spreadsheet)
                .execute();

            logger.debug("Created spreadsheet '{}'", response.getSpreadsheetId());

            return Output.builder()
                .spreadsheetId(response.getSpreadsheetId())
                .spreadsheetUrl(response.getSpreadsheetUrl())
                .build();
        } finally {
            GoogleHttpTransports.shutdown(service);
        }
    }

    @Getter
    @Builder
    public static class Output implements io.kestra.core.models.tasks.Output {

        @Schema(
            title = "Spreadsheet ID"
        )
        private String spreadsheetId;

        @Schema(
            title = "Spreadsheet URL"
        )
        private String spreadsheetUrl;

    }

}
