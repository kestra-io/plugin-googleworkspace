package io.kestra.plugin.googleworkspace.drive;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collections;

import com.google.api.client.json.gson.GsonFactory;
import com.google.api.services.drive.Drive;
import com.google.auth.http.HttpCredentialsAdapter;
import com.google.auth.oauth2.GoogleCredentials;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.triggers.AbstractTrigger;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.googleworkspace.GoogleHttpTransports;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import io.kestra.core.models.annotations.PluginProperty;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractDriveTrigger extends AbstractTrigger {

    private static final String APPLICATION_NAME = "Kestra";
    private static final String DRIVE_SCOPE = "https://www.googleapis.com/auth/drive";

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
        description = "Google service account JSON with Drive scope; if omitted, Application Default Credentials are used"
    )
    @PluginProperty(group = "execution")
    protected Property<String> serviceAccount;

    public Drive from(RunContext runContext) throws Exception {
        var transport = GoogleHttpTransports.transport(runContext, this.proxy);
        try {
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

            credentials = credentials.createScoped(Collections.singleton(DRIVE_SCOPE));

            return new Drive.Builder(
                transport,
                GsonFactory.getDefaultInstance(),
                new HttpCredentialsAdapter(credentials)
            )
                .setApplicationName(APPLICATION_NAME)
                .build();
        } catch (Exception e) {
            // the transport is only closed by callers once a client exists
            GoogleHttpTransports.shutdown(transport);
            throw e;
        }
    }
}
