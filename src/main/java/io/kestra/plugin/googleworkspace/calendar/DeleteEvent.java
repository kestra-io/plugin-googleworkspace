package io.kestra.plugin.googleworkspace.calendar;

import com.google.api.services.calendar.Calendar;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.VoidOutput;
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
            title = "Delete a calendar Event",
            full = true,
            code = """
                id: googleworkspace_calendar_delete_event
                namespace: company.team

                tasks:
                  - id: cancel_event
                    type: io.kestra.plugin.googleworkspace.calendar.DeleteEvent
                    serviceAccount: "{{ secret('GCP_SERVICE_ACCOUNT_JSON') }}"
                    calendarId: team@company.com
                    eventId: "abcdef123456"
                    sendUpdates: all
                """
        )
    }
)
@Schema(
    title = "Delete a Google Calendar event",
    description = "Removes an event from the given calendar using a service account. `sendUpdates` controls cancellation emails (`none` default; `all` or `externalOnly` to notify attendees)."
)
public class DeleteEvent extends AbstractCalendar implements RunnableTask<VoidOutput> {
    @Schema(
        title = "Calendar ID",
        description = "Email-style calendar shared with the service account"
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> calendarId;

    @Schema(
        title = "Event ID",
        description = "Identifier of the event to delete"
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> eventId;

    @Schema(
        title = "Send update emails",
        description = "Whether Google should email attendees about the deletion; default none",
        allowableValues = { "all", "none", "externalOnly" }
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    protected Property<String> sendUpdates = Property.ofValue("none");

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        Calendar service = this.connection(runContext);
        try {

            String rCalendarId = runContext.render(calendarId).as(String.class).orElseThrow();
            String rEventId = runContext.render(eventId).as(String.class).orElseThrow();
            String rSendUpdates = runContext.render(sendUpdates).as(String.class).orElse("none");

            service.events()
                .delete(rCalendarId, rEventId)
                .setSendUpdates(rSendUpdates)
                .execute();

            return null;
        } finally {
            GoogleHttpTransports.shutdown(service);
        }
    }
}
