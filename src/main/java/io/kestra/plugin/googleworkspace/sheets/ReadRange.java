package io.kestra.plugin.googleworkspace.sheets;

import java.net.URI;
import java.util.List;

import org.slf4j.Logger;

import com.google.api.services.sheets.v4.Sheets;
import com.google.api.services.sheets.v4.model.ValueRange;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.googleworkspace.GoogleHttpTransports;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Read a range from a spreadsheet",
    description = "Reads a specific A1 range with render options. Can return data or store to kestra://; metrics report row count."
)
@Plugin(
    examples = {
        @Example(
            full = true,
            code = """
                id: googleworkspace_sheets_readrange
                namespace: company.team

                tasks:
                  - id: read_range
                    type: io.kestra.plugin.googleworkspace.sheets.ReadRange
                    spreadsheetId: "1Dkd3W0OQo-wxz1rrORLP7YGSj6EBLEg74fiTdbJUIQE"
                    range: "Second One!A1:I"
                    store: true
                    valueRender: FORMATTED_VALUE
                """
        )
    },
    metrics = {
        @Metric(
            name = "rows",
            type = Counter.TYPE,
            unit = "count",
            description = "Number of rows fetched across all sheets"
        )
    }
)
public class ReadRange extends AbstractRead implements RunnableTask<ReadRange.Output> {
    @Schema(
        title = "Range",
        description = "A1 notation range (e.g., Sheet1!A1:D10); required"
    )
    @PluginProperty(group = "advanced")
    private Property<String> range;

    @Override
    public ReadRange.Output run(RunContext runContext) throws Exception {
        Sheets service = this.connection(runContext);
        try {
            Logger logger = runContext.logger();

            ValueRange response = service.spreadsheets()
                .values()
                .get(
                    runContext.render(spreadsheetId).as(String.class).orElseThrow(),
                    runContext.render(range).as(String.class).orElse(null)
                )
                .set("valueRenderOption", runContext.render(this.valueRender).as(ValueRender.class).orElseThrow().name())
                .set("dateTimeRenderOption", runContext.render(this.dateTimeRender).as(DateTimeRender.class).orElseThrow().name())
                .execute();

            List<Object> values = this.transform(response.getValues(), runContext);

            logger.info("Fetch {} rows from range '{}'", values.size(), response.getRange());

            Output.OutputBuilder builder = Output.builder()
                .size(values.size());

            if (runContext.render(this.fetch).as(Boolean.class).orElseThrow()) {
                builder.rows(values);
            } else {
                builder.uri(runContext.storage().putFile(this.store(runContext, values)));
            }

            runContext.metric(Counter.of("rows", values.size()));

            return builder
                .build();
        } finally {
            GoogleHttpTransports.shutdown(service);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "Fetched rows",
            description = "Only when fetch=true"
        )
        private List<Object> rows;

        @Schema(
            title = "Rows fetched"
        )
        private int size;

        @Schema(
            title = "Stored result URI",
            description = "Only when store=true"
        )
        private URI uri;
    }

}
