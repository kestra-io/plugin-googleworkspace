package io.kestra.plugin.googleworkspace.sheets;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import com.google.api.client.http.HttpTransport;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.services.drive.Drive;
import com.google.api.services.sheets.v4.Sheets;
import com.google.auth.http.HttpCredentialsAdapter;
import com.google.auth.oauth2.GoogleCredentials;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.AbstractTrigger;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.googleworkspace.GoogleHttpTransports;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractSheetTrigger extends AbstractTrigger {

    private static final String APPLICATION_NAME = "Kestra";

    @Schema(
        title = "Proxy",
        description = """
            Proxy used for the Google API calls and the OAuth token requests. Set `type: HTTP`, `address` and `port`, plus `username` and `password` for basic authentication.
            `type: SOCKS` is supported without authentication. Calls to the Google metadata server always bypass the proxy.
            """
    )
    @PluginProperty(group = "connection")
    protected ProxyConfiguration proxy;

    @Schema(
        title = "Service account key",
        description = "Service account JSON with Sheets and Drive access; must cover spreadsheets.readonly and drive.metadata.readonly scopes"
    )
    @PluginProperty(group = "execution")
    protected Property<String> serviceAccount;

    @Schema(
        title = "OAuth scopes",
        description = "Scopes applied to the service account credentials; defaults to Sheets readonly and Drive metadata readonly"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    protected Property<List<String>> scopes = Property.ofValue(
        Arrays.asList(
            "https://www.googleapis.com/auth/spreadsheets.readonly",
            "https://www.googleapis.com/auth/drive.metadata.readonly"
        )
    );

    protected HttpTransport httpTransport(RunContext runContext) throws Exception {
        return GoogleHttpTransports.transport(runContext, this.proxy);
    }

    protected Sheets sheetsConnection(RunContext runContext, HttpTransport transport) throws Exception {
        var transportFactory = GoogleHttpTransports.factory(transport);
        GoogleCredentials credentials;

        if (this.serviceAccount != null) {
            String rServiceAccount = runContext.render(serviceAccount)
                .as(String.class)
                .orElseThrow();

            credentials = GoogleCredentials.fromStream(
                new ByteArrayInputStream(rServiceAccount.getBytes(StandardCharsets.UTF_8)),
                transportFactory
            );
        } else {
            credentials = GoogleCredentials.getApplicationDefault(transportFactory);
        }

        var rScopes = runContext.render(scopes).asList(String.class);
        credentials = credentials.createScoped(rScopes);

        return new Sheets.Builder(
            transport,
            GsonFactory.getDefaultInstance(),
            new HttpCredentialsAdapter(credentials)
        )
            .setApplicationName(APPLICATION_NAME)
            .build();
    }

    protected Drive driveConnection(RunContext runContext, HttpTransport transport) throws Exception {
        var transportFactory = GoogleHttpTransports.factory(transport);
        GoogleCredentials credentials;

        if (this.serviceAccount != null) {
            String rServiceAccount = runContext.render(serviceAccount)
                .as(String.class)
                .orElseThrow();

            credentials = GoogleCredentials.fromStream(
                new ByteArrayInputStream(rServiceAccount.getBytes(StandardCharsets.UTF_8)),
                transportFactory
            );
        } else {
            credentials = GoogleCredentials.getApplicationDefault(transportFactory);
        }

        var rScopes = runContext.render(scopes).asList(String.class);
        credentials = credentials.createScoped(rScopes);

        return new Drive.Builder(
            transport,
            GsonFactory.getDefaultInstance(),
            new HttpCredentialsAdapter(credentials)
        )
            .setApplicationName(APPLICATION_NAME)
            .build();
    }
}
