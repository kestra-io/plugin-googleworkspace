package io.kestra.plugin.googleworkspace.calendar;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.temporal.TemporalAmount;
import java.util.*;

import org.slf4j.Logger;

import com.google.api.client.util.DateTime;
import com.google.api.services.calendar.Calendar;
import com.google.api.services.calendar.model.Event;
import com.google.api.services.calendar.model.Events;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.executions.Execution;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.PollingTriggerInterface;
import io.kestra.core.models.triggers.TriggerContext;
import io.kestra.core.models.triggers.TriggerOutput;
import io.kestra.core.models.triggers.TriggerService;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.googleworkspace.GoogleHttpTransports;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Poll Google Calendar for new events",
    description = "Polls one or more shared calendars for events created since the previous interval and starts an Execution when any are found. " +
        "Uses a service account with Calendar scope (`https://www.googleapis.com/auth/calendar`); each calendar ID must be shared with that account. " +
        "Minimum interval is PT1M (default PT5M); `maxEventsPerPoll` defaults to 100 and must be 1-2500. Errors on one calendar are logged and polling continues."
)
@Plugin(
    examples = {
        @Example(
            title = "Monitor calendar for any new event",
            full = true,
            code = """
                id: google_calendar_event_trigger
                namespace: company.team

                tasks:
                  - id: process_events
                    type: io.kestra.plugin.core.log.Log
                    message: "Found {{ trigger.events | length }} new event(s)"
                  - id: log_each_event
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.events }}"
                    tasks:
                      - id: log_event
                        type: io.kestra.plugin.core.log.Log
                        message: "Event: {{ taskrun.value.summary }} ({{ taskrun.value.id }})"

                triggers:
                  - id: watch_calendar
                    type: io.kestra.plugin.googleworkspace.calendar.EventCreatedTrigger
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_JSON') }}"
                    calendarIds:
                      - "team@company.com"
                    interval: PT5M
                """
        ),
        @Example(
            title = "Monitor specific calendar with keyword filter",
            full = true,
            code = """
                id: google_calendar_meeting_trigger
                namespace: company.team

                tasks:
                  - id: notify_meetings
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.events }}"
                    tasks:
                      - id: send_notification
                        type: io.kestra.plugin.slack.notifications.SlackIncomingWebhook
                        url: "{{ secret('SLACK_WEBHOOK') }}"
                        payload: |
                          {
                            "text": "New meeting scheduled: {{ taskrun.value.summary }} on {{ taskrun.value.start.dateTime }}"
                          }

                triggers:
                  - id: watch_meetings
                    type: io.kestra.plugin.googleworkspace.calendar.EventCreatedTrigger
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_JSON') }}"
                    calendarIds:
                      - "team-calendar@company.com"
                    searchQuery: "meeting"
                    interval: PT10M
                """
        ),
        @Example(
            title = "Monitor multiple calendars with organizer filter",
            full = true,
            code = """
                id: google_calendar_multiple_trigger
                namespace: company.team

                tasks:
                  - id: log_events
                    type: io.kestra.plugin.core.flow.ForEach
                    values: "{{ trigger.events }}"
                    tasks:
                      - id: log_event
                        type: io.kestra.plugin.core.log.Log
                        message: "Event by {{ taskrun.value.organizer.email }}: {{ taskrun.value.summary }}"

                triggers:
                  - id: watch_multiple_calendars
                    type: io.kestra.plugin.googleworkspace.calendar.EventCreatedTrigger
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_JSON') }}"
                    calendarIds:
                      - "team-calendar@company.com"
                      - "project-calendar@company.com"
                    organizerEmail: "manager@company.com"
                    interval: PT15M
                """
        )
    }
)
public class EventCreatedTrigger extends AbstractCalendarTrigger implements PollingTriggerInterface, TriggerOutput<EventCreatedTrigger.Output> {

    private static final int MAX_EVENTS_PER_POLL = 2500; // Google Calendar API maximum

    public enum EventStatus {
        CONFIRMED,
        TENTATIVE,
        CANCELLED
    }

    @Schema(
        title = "Calendar IDs",
        description = "Email-style calendar IDs shared with the service account; each calendar is polled separately."
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<List<String>> calendarIds;

    @Schema(
        title = "Free-text search filter",
        description = "Only events matching this search term will trigger an execution. " +
            "The search applies to event title, description, and location fields."
    )
    @PluginProperty(group = "advanced")
    protected Property<String> searchQuery;

    @Schema(
        title = "Organizer email filter",
        description = "Only events organized by this email address trigger an execution"
    )
    @PluginProperty(group = "advanced")
    protected Property<String> organizerEmail;

    @Schema(
        title = "Event status filter",
        description = "Only events with this status trigger executions (CONFIRMED, TENTATIVE, CANCELLED)"
    )
    @PluginProperty(group = "advanced")
    protected Property<EventStatus> eventStatus;

    @Schema(
        title = "Polling interval",
        description = "How frequently to check for new events; minimum PT1M, default PT5M"
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Duration interval = Duration.ofMinutes(5);

    @Schema(
        title = "Events processed per poll",
        description = "Upper bound on new events processed per calendar per poll; default 100, valid range 1-" + MAX_EVENTS_PER_POLL + " (API limit)"
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Integer> maxEventsPerPoll = Property.ofValue(100);

    @Override
    public Duration getInterval() {
        return this.interval;
    }

    @Override
    public Property<Integer> getReadTimeout() {
        return Property.ofValue(120);
    }

    @Override
    public Property<List<String>> getScopes() {
        return Property.ofValue(List.of("https://www.googleapis.com/auth/calendar"));
    }

    @Override
    public Optional<Execution> evaluate(ConditionContext conditionContext, TriggerContext context) throws Exception {
        RunContext runContext = conditionContext.getRunContext();
        validateConfiguration(runContext);

        Calendar calendarService = this.connection(runContext);
        try {
            return poll(conditionContext, context, calendarService);
        } finally {
            GoogleHttpTransports.shutdown(calendarService);
        }
    }

    private Optional<Execution> poll(ConditionContext conditionContext, TriggerContext context, Calendar calendarService) throws Exception {
        RunContext runContext = conditionContext.getRunContext();
        Logger logger = runContext.logger();

        // Find the time window for checking new events
        Instant lastCreatedTime = context.getNextExecutionDate() != null
            ? context.getNextExecutionDate().toInstant().minus((TemporalAmount) this.interval)
            : Instant.now().minus((TemporalAmount) this.interval);

        logger.debug("Checking for events created after: {}", lastCreatedTime);

        List<String> rCalendarIds = runContext.render(calendarIds).asList(String.class);

        List<EventMetadata> allNewEvents = new ArrayList<>();

        //Check every calendar for new events
        for (String calId : rCalendarIds) {
            try {
                List<EventMetadata> newEvents = checkCalendarForNewEvents(
                    calendarService, runContext, calId, lastCreatedTime, logger
                );
                allNewEvents.addAll(newEvents);
            } catch (Exception e) {
                logger.warn("Error checking calendar '{}': {}", calId, e.getMessage());
            }
        }

        if (allNewEvents.isEmpty()) {
            return Optional.empty();
        }

        logger.info("Found {} new event(s)", allNewEvents.size());

        // Build output with all events
        Output output = Output.builder()
            .events(allNewEvents)
            .build();

        Execution execution = TriggerService.generateExecution(this, conditionContext, context, output);

        return Optional.of(execution);
    }

    private void validateConfiguration(RunContext runContext) throws Exception {
        // Validate interval minimum
        if (this.interval.toMillis() < Duration.ofMinutes(1).toMillis()) {
            throw new IllegalArgumentException(
                "Polling interval must be at least 1 minute (PT1M)"
            );
        }

        // Validate max events per poll
        Integer rMaxEvents = runContext.render(this.maxEventsPerPoll).as(Integer.class).orElse(100);
        if (rMaxEvents < 1 || rMaxEvents > MAX_EVENTS_PER_POLL) {
            throw new IllegalArgumentException(
                "maxEventsPerPoll must be between 1 and " + MAX_EVENTS_PER_POLL
            );
        }
    }

    private List<EventMetadata> checkCalendarForNewEvents(
        Calendar calendarService,
        RunContext runContext,
        String calendarId,
        Instant lastCreatedTime,
        Logger logger) throws Exception {

        DateTime timeMin = new DateTime(lastCreatedTime.toEpochMilli());

        // Build the Calendar API request
        Calendar.Events.List request = calendarService.events().list(calendarId)
            .setTimeMin(timeMin)
            .setOrderBy("updated")
            .setSingleEvents(true)
            .setMaxResults(runContext.render(this.maxEventsPerPoll).as(Integer.class).orElse(100));

        // Add search filter if specified
        if (this.searchQuery != null) {
            String rQuery = runContext.render(this.searchQuery).as(String.class).orElse(null);
            if (rQuery != null && !rQuery.trim().isEmpty()) {
                request.setQ(rQuery);
            }
        }

        // Execute the request
        Events events = request.execute();
        List<Event> eventList = events.getItems();

        if (eventList == null || eventList.isEmpty()) {
            return Collections.emptyList();
        }

        logger.debug("Found {} events in calendar '{}', filtering for new ones...", eventList.size(), calendarId);

        return eventList.stream()
            .filter(event -> isNewEvent(event, lastCreatedTime, runContext))
            .map(this::convertToEventMetadata)
            .toList();
    }

    protected boolean isNewEvent(Event event, Instant lastCreatedTime, RunContext runContext) {
        try {
            // Check if event was created after our last check time
            if (event.getCreated() != null) {
                Instant eventCreatedTime = Instant.ofEpochMilli(event.getCreated().getValue());
                if (!eventCreatedTime.isAfter(lastCreatedTime)) {
                    return false;
                }
            }

            // Filter by organizer email if specified
            if (this.organizerEmail != null && event.getOrganizer() != null) {
                String rOrganizerEmail = runContext.render(this.organizerEmail).as(String.class).orElse(null);
                if (rOrganizerEmail != null && !rOrganizerEmail.equalsIgnoreCase(event.getOrganizer().getEmail())) {
                    return false;
                }
            }

            // Filter by event status if specified
            if (this.eventStatus != null) {
                EventStatus rEventStatus = runContext.render(this.eventStatus).as(EventStatus.class).orElse(null);
                if (rEventStatus != null && !rEventStatus.name().equalsIgnoreCase(event.getStatus())) {
                    return false;
                }
            }

            return true;
        } catch (Exception e) {
            // If there's any error evaluating the event, exclude it to be safe
            return false;
        }
    }

    protected EventMetadata convertToEventMetadata(Event event) {
        return EventMetadata.builder()
            .id(event.getId())
            .summary(event.getSummary())
            .description(event.getDescription())
            .location(event.getLocation())
            .status(event.getStatus())
            .htmlLink(event.getHtmlLink())
            .created(parseDateTime(event.getCreated()))
            .updated(parseDateTime(event.getUpdated()))
            .start(convertEventDateTime(event.getStart()))
            .end(convertEventDateTime(event.getEnd()))
            .organizer(convertOrganizer(event.getOrganizer()))
            .visibility(event.getVisibility())
            .eventType(event.getEventType())
            .build();
    }

    private ZonedDateTime parseDateTime(DateTime dateTime) {
        if (dateTime == null) {
            return null;
        }
        return ZonedDateTime.ofInstant(
            Instant.ofEpochMilli(dateTime.getValue()),
            ZoneId.systemDefault()
        );
    }

    private EventCreatedTrigger.EventDateTime convertEventDateTime(com.google.api.services.calendar.model.EventDateTime eventDateTime) {
        if (eventDateTime == null) {
            return null;
        }
        return EventCreatedTrigger.EventDateTime.builder()
            .dateTime(parseDateTime(eventDateTime.getDateTime()))
            .date(eventDateTime.getDate() != null ? eventDateTime.getDate().toString() : null)
            .timeZone(eventDateTime.getTimeZone())
            .build();
    }

    private EventCreatedTrigger.Organizer convertOrganizer(com.google.api.services.calendar.model.Event.Organizer organizer) {
        if (organizer == null) {
            return null;
        }
        return EventCreatedTrigger.Organizer.builder()
            .email(organizer.getEmail())
            .displayName(organizer.getDisplayName())
            .self(organizer.getSelf())
            .build();
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(
            title = "List of new events found during the poll",
            description = "All new events created since the last polling interval."
        )
        private List<EventMetadata> events;
    }

    @Builder
    @Getter
    public static class EventMetadata implements io.kestra.core.models.tasks.Output {
        @Schema(title = "The event ID")
        @PluginProperty(group = "advanced")
        private String id;

        @Schema(title = "The event title/summary")
        @PluginProperty(group = "advanced")
        private String summary;

        @Schema(title = "The event description")
        @PluginProperty(group = "advanced")
        private String description;

        @Schema(title = "The event location")
        @PluginProperty(group = "advanced")
        private String location;

        @Schema(title = "The event status")
        @PluginProperty(group = "advanced")
        private String status;

        @Schema(title = "Link to the event in Google Calendar")
        @PluginProperty(group = "advanced")
        private String htmlLink;

        @Schema(title = "When the event was created")
        @PluginProperty(group = "advanced")
        private ZonedDateTime created;

        @Schema(title = "When the event was last updated")
        @PluginProperty(group = "advanced")
        private ZonedDateTime updated;

        @Schema(title = "The start time of the event")
        private EventCreatedTrigger.EventDateTime start;

        @Schema(title = "The end time of the event")
        private EventCreatedTrigger.EventDateTime end;

        @Schema(title = "The organizer of the event")
        private EventCreatedTrigger.Organizer organizer;

        @Schema(title = "Visibility of the event")
        @PluginProperty(group = "advanced")
        private String visibility;

        @Schema(title = "Type of the event")
        @PluginProperty(group = "advanced")
        private String eventType;
    }

    @Builder
    @Getter
    public static class EventDateTime {
        @Schema(title = "The date and time")
        @PluginProperty(group = "advanced")
        private ZonedDateTime dateTime;

        @Schema(title = "The date (for all-day events)")
        @PluginProperty(group = "advanced")
        private String date;

        @Schema(title = "The time zone")
        @PluginProperty(group = "processing")
        private String timeZone;
    }

    @Builder
    @Getter
    public static class Organizer {
        @Schema(title = "The organizer's email")
        @PluginProperty(group = "advanced")
        private String email;

        @Schema(title = "The organizer's display name")
        @PluginProperty(group = "advanced")
        private String displayName;

        @Schema(title = "Whether this is the current user")
        @PluginProperty(group = "advanced")
        private Boolean self;
    }
}
