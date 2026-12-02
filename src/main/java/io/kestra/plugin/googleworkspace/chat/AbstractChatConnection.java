package io.kestra.plugin.googleworkspace.chat;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Map;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.http.client.configurations.TimeoutConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractChatConnection extends Task implements RunnableTask<VoidOutput> {
    /** Matches the readIdleTimeout default, so an unset `options` keeps the ceiling it had before the SDK. */
    protected static final Duration DEFAULT_READ_TIMEOUT = Duration.of(5, ChronoUnit.MINUTES);

    @Schema(
        title = "Configure HTTP client options",
        description = "Optional HTTP settings (timeouts, charset, headers, proxy) applied to webhook calls"
    )
    @PluginProperty(dynamic = true, group = "advanced")
    protected RequestOptions options;

    protected HttpConfiguration httpClientConfigurationWithOptions() throws IllegalVariableEvaluationException {
        HttpConfiguration.HttpConfigurationBuilder configuration = HttpConfiguration.builder();

        if (this.options != null) {

            configuration
                .timeout(
                    TimeoutConfiguration.builder()
                        .connectTimeout(this.options.getConnectTimeout())
                        .readIdleTimeout(this.options.getReadIdleTimeout())
                        .build()
                )
                .defaultCharset(this.options.getDefaultCharset())
                .proxy(this.options.getProxy());
        }

        return configuration.build();
    }

    protected HttpRequest.HttpRequestBuilder createRequestBuilder(
        RunContext runContext) throws IllegalVariableEvaluationException {

        HttpRequest.HttpRequestBuilder builder = HttpRequest.builder();

        if (this.options != null && this.options.getHeaders() != null) {
            Map<String, String> headers = runContext.render(this.options.getHeaders())
                .asMap(String.class, String.class);

            if (headers != null) {
                headers.forEach(builder::addHeader);
            }
        }
        return builder;
    }

    @Getter
    @Builder
    public static class RequestOptions {
        @Schema(
            title = "Connect timeout for webhook calls",
            description = "Max time to open the connection before failing"
        )
        @PluginProperty(group = "execution")
        private final Property<Duration> connectTimeout;

        @Schema(
            title = "Read timeout for responses",
            description = "Max time to read data before failing; default PT10S"
        )
        @Builder.Default
        @PluginProperty(group = "execution")
        private final Property<Duration> readTimeout = Property.ofValue(Duration.ofSeconds(10));

        @Schema(
            title = "Idle timeout during read",
            description = "Idle time on an open connection before closing; default PT5M"
        )
        @Builder.Default
        @PluginProperty(group = "execution")
        private final Property<Duration> readIdleTimeout = Property.ofValue(Duration.of(5, ChronoUnit.MINUTES));

        @Deprecated
        @Schema(
            title = "Connection pool idle timeout",
            description = """
                Deprecated, this option has no effect: neither Kestra's HTTP client nor the Google Chat client supports a connection pool idle timeout.
                """
        )
        @Builder.Default
        @PluginProperty(group = "deprecated")
        private final Property<Duration> connectionPoolIdleTimeout = Property.ofValue(Duration.ofSeconds(0));

        @Deprecated
        @Schema(
            title = "Maximum response body size",
            description = """
                Deprecated, this option has no effect: neither Kestra's HTTP client nor the Google Chat client limits the response size.
                """
        )
        @Builder.Default
        @PluginProperty(group = "deprecated")
        private final Property<Integer> maxContentLength = Property.ofValue(1024 * 1024 * 10);

        @Schema(
            title = "Default charset for requests",
            description = "Request charset, default UTF-8. Only applies when the URL is not a Chat API message path, the Chat API is UTF-8 only."
        )
        @Builder.Default
        @PluginProperty(group = "advanced")
        private final Property<Charset> defaultCharset = Property.ofValue(StandardCharsets.UTF_8);

        @Schema(
            title = "Custom HTTP request headers",
            description = "Optional headers to add to every request"
        )
        @PluginProperty(group = "advanced")
        public Property<Map<String, String>> headers;

        @Schema(
            title = "Proxy",
            description = """
                Proxy for every send. Set `type: HTTP`, `address` and `port`, plus `username` and `password` for basic authentication.
                When set, the message is sent as a plain HTTP POST to the webhook URL.
                """
        )
        @PluginProperty(group = "connection")
        private final ProxyConfiguration proxy;
    }
}
