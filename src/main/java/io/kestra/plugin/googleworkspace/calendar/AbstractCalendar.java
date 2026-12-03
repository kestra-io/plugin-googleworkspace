package io.kestra.plugin.googleworkspace.calendar;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.List;

import com.google.api.services.calendar.Calendar;
import com.google.api.services.calendar.CalendarScopes;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.googleworkspace.AbstractTask;
import io.kestra.plugin.googleworkspace.GoogleHttpTransports;

import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractCalendar extends AbstractTask {
    @Builder.Default
    protected Property<List<String>> scopes = Property.ofValue(List.of(CalendarScopes.CALENDAR));

    protected Calendar connection(RunContext runContext) throws IllegalVariableEvaluationException, IOException, GeneralSecurityException {
        var transport = this.httpTransport(runContext);
        try {
            var credentials = this.credentials(runContext, transport);

            return new Calendar.Builder(transport, JSON_FACTORY, credentials)
                .setApplicationName("Kestra")
                .build();
        } catch (Exception e) {
            // the transport is only closed by callers once a client exists
            GoogleHttpTransports.shutdown(transport);
            throw e;
        }
    }
}
