package io.kestra.plugin.googleworkspace.drive;

import java.io.*;
import java.net.URI;

import org.slf4j.Logger;

import com.google.api.services.drive.Drive;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.executions.metrics.Counter;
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
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: googleworkspace_drive_download
                namespace: company.team

                tasks:
                  - id: download
                    type: io.kestra.plugin.googleworkspace.drive.Download
                    fileId: "1Dkd3W0OQo-wxz1rrORLP7YGSj6EBLEg74fiTdbJUIQE"
                """
        )
    },
    metrics = {
        @Metric(
            name = "size",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of files returned by the list query"
        )
    }
)
@Schema(
    title = "Download a Drive file to Kestra storage",
    description = "Downloads file content by ID using a service account and stores it in internal storage. Uses supportsAllDrives; metrics include file size."
)
public class Download extends AbstractDrive implements RunnableTask<Download.Output> {
    @Schema(
        title = "File ID to download",
        description = "Drive file ID; supports Shared Drives"
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> fileId;

    @Override
    public Output run(RunContext runContext) throws Exception {
        Drive service = this.connection(runContext);
        try {
            Logger logger = runContext.logger();
            String fileId = runContext.render(this.fileId).as(String.class).orElseThrow();

            File tempFile = runContext.workingDir().createTempFile().toFile();
            try (BufferedOutputStream outputStream = new BufferedOutputStream(new FileOutputStream(tempFile))) {
                Drive.Files.Get get = service.files().get(fileId);
                com.google.api.services.drive.model.File file = get
                    .setFields("id, name, size, version, createdTime, parents, trashed, mimeType")
                    .setSupportsAllDrives(true)
                    .execute();

                get.executeMediaAndDownloadTo(outputStream);
                outputStream.flush();

                runContext.metric(Counter.of("size", file.size()));

                logger.debug("Download from '{}'", fileId);

                return Output
                    .builder()
                    .uri(runContext.storage().putFile(tempFile))
                    .file(io.kestra.plugin.googleworkspace.drive.models.File.of(file))
                    .build();
            }
        } finally {
            GoogleHttpTransports.shutdown(service);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Kestra storage URI",
            description = "kestra:// URI where the content was written"
        )
        private final URI uri;

        @Schema(
            title = "Downloaded file metadata"
        )
        private final io.kestra.plugin.googleworkspace.drive.models.File file;
    }
}
