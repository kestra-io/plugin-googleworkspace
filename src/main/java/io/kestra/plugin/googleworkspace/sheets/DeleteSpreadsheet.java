package io.kestra.plugin.googleworkspace.sheets;

import java.util.List;

import com.google.api.client.googleapis.json.GoogleJsonResponseException;
import com.google.api.services.drive.Drive;
import com.google.api.services.drive.DriveScopes;
import com.google.api.services.sheets.v4.Sheets;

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
    title = "Delete a Google Spreadsheet",
    description = "Deletes a spreadsheet by ID using a service account; calls Drive delete under the hood"
)
@Plugin(
    examples = {
        @Example(
            title = "Deletes a spreadsheet in google workspace",
            full = true,
            code = """
                         id: googleworkspace_sheets_delete
                         namespace: company.team

                         inputs:
                           - id: serviceAccount
                             type: STRING

                         tasks:
                           - id: delete_spreadsheet
                             type: io.kestra.plugin.googleworkspace.sheets.DeleteSpreadsheet
                             serviceAccount: "{{ inputs.serviceAccount }}"
                             spreadsheetId: "xxxxxxxxxxxxxxxx"
                """
        )
    }
)
public class DeleteSpreadsheet extends AbstractSheet implements RunnableTask<DeleteSpreadsheet.Output> {

    @Schema(
        title = "Spreadsheet ID",
        description = "ID of the spreadsheet to delete"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> spreadsheetId;

    @Override
    public Output run(RunContext runContext) throws Exception {
        Sheets services = this.connection(runContext);
        try {

            String spreadsheetId = runContext.render(this.spreadsheetId).as(String.class).orElseThrow();

            try {
                services.spreadsheets()
                    .get(spreadsheetId)
                    .execute();
            } catch (GoogleJsonResponseException exception) {
                throw new IllegalArgumentException("Spreadsheet not found: " + spreadsheetId);
            }

            // Sheets scope cannot delete a file, so Drive gets its own credentials on the same transport
            var transport = services.getRequestFactory().getTransport();
            var driveCredentials = this.credentials(runContext, transport, Property.ofValue(List.of(DriveScopes.DRIVE)));
            var drive = new Drive.Builder(transport, JSON_FACTORY, driveCredentials)
                .setApplicationName("Kestra")
                .build();

            drive.files()
                .delete(spreadsheetId)
                .setSupportsAllDrives(true)
                .execute();

            runContext.logger().debug("Deleted '{}'", spreadsheetId);

            return Output.builder()
                .spreadsheetId(spreadsheetId)
                .build();
        } finally {
            GoogleHttpTransports.shutdown(services);
        }
    }

    @Getter
    @Builder
    public static class Output implements io.kestra.core.models.tasks.Output {

        @Schema(
            title = "Deleted spreadsheet ID"
        )
        private String spreadsheetId;

    }

}
