package io.kestra.plugin.googleworkspace.calendar;

import java.util.List;
import java.util.Map;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.api.client.util.DateTime;
import com.google.api.services.calendar.Calendar;
import com.google.api.services.calendar.model.Events;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;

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
    examples = @Example(
        full = true,
        code = """
                id: googleworkspace_calendar_list_events
                namespace: company.team

                tasks:
                  - id: list_events
                    type: io.kestra.plugin.googleworkspace.calendar.ListEvents
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_JSON') }}"
                    calendarId: team@company.com
                    timeMin: "2025-08-10T00:00:00Z"
                    timeMax: "2025-08-12T00:00:00Z"
                    q: "standup"
                    singleEvents: true
                    orderBy: startTime
                    showDeleted: false
                    maxResults: 100
            """
    )
)
@Schema(
    title = "List Google Calendar events with filters",
    description = "Retrieves events from a shared calendar using time range, keyword, and pagination filters. Defaults: `singleEvents` true (expands recurring), `showDeleted` false. `orderBy` supports startTime (requires singleEvents) or updated; `maxResults` up to 2500."
)
public class ListEvents extends AbstractCalendar implements RunnableTask<ListEvents.Output> {
    @Schema(
        title = "Calendar ID",
        description = "Email-style calendar shared with the service account, e.g. team@company.com"
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> calendarId;

    @Schema(
        title = "Start time lower bound",
        description = "RFC3339 timestamp for earliest event start (timeMin)"
    )
    @PluginProperty(group = "advanced")
    protected Property<String> timeMin;

    @Schema(
        title = "End time upper bound",
        description = "RFC3339 timestamp for latest event end (timeMax)"
    )
    @PluginProperty(group = "advanced")
    protected Property<String> timeMax;

    @Schema(
        title = "Keyword search",
        description = "Free-text query across summary, description, and location"
    )
    @PluginProperty(group = "advanced")
    protected Property<String> q;

    @Schema(
        title = "Return single instances",
        description = "When true (default), expands recurring events"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    protected Property<Boolean> singleEvents = Property.ofValue(true);

    @Schema(
        title = "Order by",
        description = "startTime (requires singleEvents=true) or updated"
    )
    @PluginProperty(group = "processing")
    protected Property<String> orderBy;

    @Schema(
        title = "Include cancelled",
        description = "Whether to include cancelled events; default false"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    protected Property<Boolean> showDeleted = Property.ofValue(false);

    @Schema(
        title = "Max results",
        description = "Number of events per page (1–2500)"
    )
    @PluginProperty(group = "processing")
    protected Property<Integer> maxResults;

    @Schema(
        title = "Page token",
        description = "Pagination token from a previous response"
    )
    @PluginProperty(group = "connection")
    protected Property<String> pageToken;

    @Override
    public Output run(RunContext runContext) throws Exception {
        Calendar service = this.connection(runContext);
        try {

            String rCalendarId = runContext.render(calendarId).as(String.class).orElseThrow();
            String rTimeMin = runContext.render(timeMin).as(String.class).orElse(null);
            String rTimeMax = runContext.render(timeMax).as(String.class).orElse(null);
            String rQuery = runContext.render(q).as(String.class).orElse(null);
            Boolean rSingle = runContext.render(singleEvents).as(Boolean.class).orElse(true);
            String rOrderBy = runContext.render(orderBy).as(String.class).orElse(null);
            Boolean rShowDeleted = runContext.render(showDeleted).as(Boolean.class).orElse(false);
            Integer rMaxResults = runContext.render(maxResults).as(Integer.class).orElse(null);
            String rPageToken = runContext.render(pageToken).as(String.class).orElse(null);

            var req = service.events().list(rCalendarId);

            if (rTimeMin != null) {
                req.setTimeMin(new DateTime(rTimeMin));
            }

            if (rTimeMax != null) {
                req.setTimeMax(new DateTime(rTimeMax));
            }
            if (rQuery != null) {
                req.setQ(rQuery);
            }

            req.setSingleEvents(rSingle);

            if (rOrderBy != null) {
                req.setOrderBy(rOrderBy);
            }

            req.setShowDeleted(rShowDeleted);

            if (rMaxResults != null) {
                req.setMaxResults(rMaxResults);
            }

            if (rPageToken != null) {
                req.setPageToken(rPageToken);
            }

            Events rResp = req.execute();

            List<io.kestra.plugin.googleworkspace.calendar.models.Event> rEvents = rResp.getItems() == null
                ? List.of()
                : rResp.getItems().stream()
                    .map(io.kestra.plugin.googleworkspace.calendar.models.Event::of)
                    .toList();

            List<Map<String, Object>> rMetadataList = rResp.getItems() == null
                ? List.of()
                : rResp.getItems().stream()
                    .map(ev -> JacksonMapper.ofJson().convertValue(ev, new TypeReference<Map<String, Object>>() {
                    }))
                    .toList();

            return Output.builder()
                .events(rEvents)
                .metadataList(rMetadataList)
                .nextPageToken(rResp.getNextPageToken())
                .build();
        } finally {
            GoogleHttpTransports.shutdown(service);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Matched events")
        private final List<io.kestra.plugin.googleworkspace.calendar.models.Event> events;

        @Schema(title = "Raw event metadata")
        private final List<Map<String, Object>> metadataList;

        @Schema(title = "Next page token")
        private final String nextPageToken;
    }
}
