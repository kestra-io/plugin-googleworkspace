package io.kestra.plugin.googleworkspace.mail;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.List;

import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.json.JsonFactory;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.services.gmail.Gmail;
import com.google.api.services.gmail.GmailScopes;
import com.google.auth.http.HttpCredentialsAdapter;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.UserCredentials;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.googleworkspace.GoogleHttpTransports;
import io.kestra.plugin.googleworkspace.OAuthInterface;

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
public abstract class AbstractMail extends Task implements OAuthInterface {
    protected static final JsonFactory JSON_FACTORY = GsonFactory.getDefaultInstance();

    @Schema(
        title = "OAuth client ID",
        description = "Google OAuth 2.0 client ID for the Gmail project"
    )
    @NotNull
    @PluginProperty(group = "main")
    protected Property<String> clientId;

    @Schema(
        title = "OAuth client secret",
        description = "Google OAuth 2.0 client secret"
    )
    @NotNull
    @PluginProperty(group = "main", secret = true)
    protected Property<String> clientSecret;

    @Schema(
        title = "OAuth refresh token",
        description = "Refresh token obtained via OAuth consent; used to mint access tokens"
    )
    @NotNull
    @PluginProperty(group = "main", secret = true)
    protected Property<String> refreshToken;

    @Schema(
        title = "OAuth access token",
        description = "Optional access token; if absent, one is fetched from the refresh token"
    )
    @PluginProperty(group = "connection", secret = true)
    protected Property<String> accessToken;

    @Builder.Default
    protected Property<List<String>> scopes = Property.ofValue(
        List.of(
            GmailScopes.GMAIL_MODIFY,
            GmailScopes.GMAIL_READONLY,
            GmailScopes.GMAIL_SEND
        )
    );

    @Schema(
        title = "Proxy",
        description = """
            Proxy used for the Google API calls and the OAuth token requests. Set `type: HTTP`, `address` and `port`, plus `username` and `password` for basic authentication.
            `type: SOCKS` is supported without authentication. Calls to the Google metadata server always bypass the proxy.
            """
    )
    @PluginProperty(group = "connection")
    protected ProxyConfiguration proxy;

    @Builder.Default
    protected Property<Integer> readTimeout = Property.ofValue(120);

    protected Gmail connection(RunContext runContext) throws IllegalVariableEvaluationException, IOException, GeneralSecurityException {
        var transport = this.httpTransport(runContext);
        try {
            var credentials = this.oauthCredentials(runContext, transport);

            return new Gmail.Builder(transport, JSON_FACTORY, credentials)
                .setApplicationName("Kestra")
                .build();
        } catch (Exception e) {
            // the transport is only closed by callers once a client exists
            GoogleHttpTransports.shutdown(transport);
            throw e;
        }
    }

    protected HttpCredentialsAdapter oauthCredentials(RunContext runContext, HttpTransport transport) throws IllegalVariableEvaluationException, IOException {
        // Get OAuth parameters
        String rClientId = runContext.render(this.clientId).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("clientId is required for OAuth authentication"));
        String rClientSecret = runContext.render(this.clientSecret).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("clientSecret is required for OAuth authentication"));
        String rRefreshToken = runContext.render(this.refreshToken).as(String.class)
            .orElseThrow(() -> new IllegalArgumentException("refreshToken is required for OAuth authentication"));

        // Optional access token
        String rAccessToken = runContext.render(this.accessToken).as(String.class).orElse(null);

        runContext.logger().debug("Setting up OAuth credentials for Gmail API");

        // Create UserCredentials for OAuth
        UserCredentials.Builder credentialsBuilder = UserCredentials.newBuilder()
            .setHttpTransportFactory(GoogleHttpTransports.factory(transport))
            .setClientId(rClientId)
            .setClientSecret(rClientSecret)
            .setRefreshToken(rRefreshToken);

        if (rAccessToken != null && !rAccessToken.trim().isEmpty()) {
            credentialsBuilder.setAccessToken(new AccessToken(rAccessToken, null));
            runContext.logger().debug("Using provided access token for authentication");
        }

        GoogleCredentials credentials = credentialsBuilder.build();

        // Apply scopes if specified
        var rScopes = runContext.render(this.scopes).asList(String.class);
        if (rScopes != null && !rScopes.isEmpty()) {
            credentials = credentials.createScoped(rScopes);
            runContext.logger().debug("Applied {} OAuth scopes", rScopes.size());
        }

        var rTimeout = runContext.render(this.readTimeout).as(Integer.class).orElse(120);
        return new HttpCredentialsAdapter(credentials) {
            @Override
            public void initialize(HttpRequest request) throws IOException {
                super.initialize(request);
                request.setReadTimeout(rTimeout * 1000);
            }
        };
    }

    protected HttpTransport httpTransport(RunContext runContext) throws GeneralSecurityException, IOException, IllegalVariableEvaluationException {
        return GoogleHttpTransports.transport(runContext, proxy);
    }
}
