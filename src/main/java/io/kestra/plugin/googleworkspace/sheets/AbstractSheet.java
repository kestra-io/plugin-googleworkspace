package io.kestra.plugin.googleworkspace.sheets;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.List;

import com.google.api.client.http.HttpBackOffUnsuccessfulResponseHandler;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.client.http.HttpResponse;
import com.google.api.client.util.ExponentialBackOff;
import com.google.api.services.sheets.v4.Sheets;
import com.google.api.services.sheets.v4.SheetsScopes;
import com.google.auth.http.HttpCredentialsAdapter;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.googleworkspace.GoogleHttpTransports;
import io.kestra.plugin.googleworkspace.AbstractTask;

import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractSheet extends AbstractTask {
    @Builder.Default
    protected Property<List<String>> scopes = Property.ofValue(List.of(SheetsScopes.SPREADSHEETS));

    protected Sheets connection(RunContext runContext) throws IllegalVariableEvaluationException, IOException, GeneralSecurityException {
        var transport = this.httpTransport(runContext);
        HttpCredentialsAdapter credentials;
        try {
            credentials = this.credentials(runContext, transport);
        } catch (Exception e) {
            // the transport is only closed by callers once a client exists
            GoogleHttpTransports.shutdown(transport);
            throw e;
        }

        HttpRequestInitializer initializer = request ->
        {
            credentials.initialize(request);

            ExponentialBackOff backOff = new ExponentialBackOff.Builder()
                .setInitialIntervalMillis(1000)
                .setMaxIntervalMillis(10_000)
                .setMaxElapsedTimeMillis(120_000)
                .build();

            request.setUnsuccessfulResponseHandler(
                new HttpBackOffUnsuccessfulResponseHandler(backOff)
                    .setBackOffRequired(this::shouldRetry)
            );
        };

        return new Sheets.Builder(transport, JSON_FACTORY, initializer)
            .setApplicationName("Kestra")
            .build();
    }

    private boolean shouldRetry(HttpResponse response) {
        int status = response.getStatusCode();
        return status == 429 || status >= 500;
    }
}
