package io.kestra.plugin.googleworkspace.chat;

import java.util.Map;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.VoidOutput;
import io.kestra.core.plugins.notifications.ExecutionInterface;
import io.kestra.core.plugins.notifications.ExecutionService;
import io.kestra.core.runners.RunContext;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Send execution summary to Google Chat",
    description = "Posts a templated message with execution link, ID, namespace, flow name, start time, duration, and status; includes failing task when applicable. Use in flows triggered by Flow alerts, not in `errors` handlers—prefer GoogleChatIncomingWebhook there."
)
@Plugin(
    examples = {
        @Example(
            title = "Send a Google Chat notification on a failed flow execution.",
            full = true,
            code = """
                id: failure_alert
                namespace: company.team

                tasks:
                  - id: send_alert
                    type: io.kestra.plugin.googleworkspace.chat.GoogleChatExecution
                    url: "{{ secret('GOOGLE_WEBHOOK') }}" # format: https://chat.googleapis.com/v1/spaces/xzy/messages
                    text: "Google Chat Notification"
                    executionId: "{{trigger.executionId}}"

                triggers:
                  - id: failed_prod_workflows
                    type: io.kestra.plugin.core.trigger.Flow
                    conditions:
                      - type: io.kestra.plugin.core.condition.ExecutionStatus
                        in:
                          - FAILED
                          - WARNING
                      - type: io.kestra.plugin.core.condition.ExecutionNamespace
                        namespace: prod
                        prefix: true
                """
        )
    },
    aliases = "io.kestra.plugin.notifications.google.GoogleChatExecution"
)
public class GoogleChatExecution extends GoogleChatTemplate implements ExecutionInterface {
    @Builder.Default
    @PluginProperty(group = "advanced")
    private final Property<String> executionId = Property.ofExpression("{{ execution.id }}");
    @PluginProperty(group = "destination")
    private Property<Map<String, Object>> customFields;
    @PluginProperty(group = "destination")
    private Property<String> customMessage;

    @Schema(
        title = "Send the summary as a card",
        description = "When true, posts a Google Chat cardsV2 card with a header, execution details and an `Open execution` button instead of the plain text message. Defaults to false"
    )
    @Builder.Default
    @PluginProperty(group = "advanced")
    private Property<Boolean> useCard = Property.ofValue(false);

    @Override
    public VoidOutput run(RunContext runContext) throws Exception {
        var rUseCard = runContext.render(this.useCard).as(Boolean.class).orElse(false);
        this.templateUri = Property.ofValue(rUseCard ? "google-chat-card-template.peb" : "google-chat-template.peb");
        this.templateRenderMap = Property.ofValue(ExecutionService.executionMap(runContext, this));

        return super.run(runContext);
    }
}
