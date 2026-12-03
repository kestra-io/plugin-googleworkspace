package io.kestra.plugin.googleworkspace;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.api.client.http.HttpRequest;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.json.JsonFactory;
import com.google.api.client.json.gson.GsonFactory;
import com.google.auth.http.HttpCredentialsAdapter;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractTask extends Task implements GcpInterface {
    protected static final JsonFactory JSON_FACTORY = GsonFactory.getDefaultInstance();

    protected Property<String> serviceAccount;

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

    protected HttpCredentialsAdapter credentials(RunContext runContext, HttpTransport transport) throws IllegalVariableEvaluationException, IOException {
        return this.credentials(runContext, transport, this.getScopes());
    }

    protected HttpCredentialsAdapter credentials(RunContext runContext, HttpTransport transport, Property<List<String>> scopes) throws IllegalVariableEvaluationException, IOException {
        var transportFactory = GoogleHttpTransports.factory(transport);
        GoogleCredentials credentials;

        if (serviceAccount != null) {
            String serviceAccount = runContext.render(this.serviceAccount).as(String.class).orElseThrow();
            ByteArrayInputStream byteArrayInputStream = new ByteArrayInputStream(serviceAccount.getBytes());
            credentials = ServiceAccountCredentials.fromStream(byteArrayInputStream, transportFactory);
            Logger logger = runContext.logger();

            if (logger.isTraceEnabled()) {
                byteArrayInputStream.reset();
                Map<String, String> jsonKey = JacksonMapper.ofJson().readValue(byteArrayInputStream, new TypeReference<>() {
                });
                if (jsonKey.containsKey("client_email")) {
                    logger.trace(" • Using service account: {}", jsonKey.get("client_email"));
                }
            }
        } else {
            credentials = GoogleCredentials.getApplicationDefault(transportFactory);
        }

        var renderedScopes = runContext.render(scopes).asList(String.class);
        if (!renderedScopes.isEmpty()) {
            credentials = credentials.createScoped(renderedScopes);
        }

        var renderedTiemout = runContext.render(this.readTimeout).as(Integer.class).orElseThrow();
        return new HttpCredentialsAdapter(credentials) {
            @Override
            public void initialize(HttpRequest request) throws IOException {
                super.initialize(request);

                request.setReadTimeout(renderedTiemout * 1000);
            }
        };
    }

    protected HttpTransport httpTransport(RunContext runContext) throws GeneralSecurityException, IOException, IllegalVariableEvaluationException {
        return GoogleHttpTransports.transport(runContext, proxy);
    }
}
