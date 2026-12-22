package io.kestra.plugin.googleworkspace.chat;

import java.io.IOException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Objects;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.repositories.LocalFlowRepositoryLoader;
import io.kestra.core.runners.TestRunner;
import io.kestra.core.serializers.JacksonMapper;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

@KestraTest
public class GoogleChatExecutionTest extends AbstractChatTest {

    @Inject
    protected TestRunner runner;

    @Inject
    protected LocalFlowRepositoryLoader repositoryLoader;

    @BeforeEach
    protected void init() throws IOException, URISyntaxException {
        FakeWebhookController.data = null;
        FakeWebhookController.headers.clear();

        repositoryLoader.load(Objects.requireNonNull(getClass().getClassLoader().getResource("flows/common")));
        repositoryLoader.load(Objects.requireNonNull(getClass().getClassLoader().getResource("flows/chat")));
        this.runner.run();
    }

    @Test
    void flow() throws Exception {
        var failedExecution = runAndCaptureExecution(
            "main-flow-that-fails",
            "google"
        );

        String receivedData = waitForWebhookData(() -> FakeWebhookController.data, 5000);

        assertThat(receivedData, containsString("https://mysuperhost.com/kestra/ui"));
        assertThat(receivedData, containsString(failedExecution.getId()));
        assertThat(receivedData, containsString("Failed on task `failed`"));
        assertThat(receivedData, containsString("Final task ID failed"));
        assertThat(receivedData, containsString("Kestra Google notification"));
        assertThat(receivedData, containsString("Custom failure message for Google Chat"));
        assertThat(receivedData, containsString("environment: production"));
        assertThat(receivedData, containsString("team: sre-core"));
    }

    @Test
    void flowSuccessful() throws Exception {
        var execution = runAndCaptureExecution(
            "main-flow-that-succeeds",
            "google-successful"
        );

        String receivedData = waitForWebhookData(() -> FakeWebhookController.data, 5000);

        assertThat(receivedData, containsString("https://mysuperhost.com/kestra/ui"));
        assertThat(receivedData, containsString(execution.getId()));
        assertThat(FakeWebhookController.data, not(containsString("Failed on task `failed`")));
        assertThat(FakeWebhookController.data, containsString("Final task ID success"));
        assertThat(receivedData, containsString("Kestra Google notification"));
        // this flow points at the Chat API path, so the templated payload must survive the typed Message round trip
        assertThat(FakeWebhookController.headers, hasKey("x-goog-api-client"));
    }

    @Test
    void flowCard() throws Exception {
        var failedExecution = runAndCaptureExecution(
            "main-flow-that-fails-card",
            "google-card"
        );

        // notifications of earlier tests can still arrive here, so wait for the card of this execution
        String receivedData = waitForWebhookData(() ->
        {
            var data = FakeWebhookController.data;
            return data != null && data.contains("cardsV2") && data.contains(failedExecution.getId()) ? data : null;
        }, 5000);

        var card = JacksonMapper.ofJson().readTree(receivedData).at("/cardsV2/0/card");
        assertThat(card.isMissingNode(), is(false));
        assertThat(card.at("/header/title").asText(), containsString("main-flow-that-fails-card"));

        var widgets = card.at("/sections/0/widgets");
        var texts = new ArrayList<String>();
        widgets.forEach(w ->
        {
            var text = w.at("/decoratedText/text");
            if (!text.isMissingNode()) {
                // Chat rejects a non-string decoratedText.text with a 400
                assertThat(w.toString(), text.isTextual(), is(true));
            }
            texts.add("%s=%s".formatted(w.at("/decoratedText/topLabel").asText(), text.asText()));
        });
        assertThat(texts, hasItem("Execution ID=%s".formatted(failedExecution.getId())));
        assertThat(texts, hasItem("environment=production"));
        assertThat(texts, hasItem("quote=say \"hello\""));
        assertThat(texts, hasItem("retries=3"));

        var url = card.at("/sections/1/widgets/0/buttonList/buttons/0/onClick/openLink/url").asText();
        assertThat(url, containsString("https://mysuperhost.com/kestra/ui"));
        assertThat(url, containsString(failedExecution.getId()));
        assertThat(FakeWebhookController.headers, hasKey("x-goog-api-client"));
    }

    @Test
    void flowWithoutMatchingTaskRuns() throws Exception {
        var execution = runAndCaptureExecution(
            "main-flow-that-warns",
            "google-no-task-run"
        );

        // the card task runs after the text task, so its card arriving means both templates rendered
        String receivedData = waitForWebhookData(() ->
        {
            var data = FakeWebhookController.data;
            return data != null && data.contains("cardsV2") && data.contains(execution.getId()) ? data : null;
        }, 5000);

        var card = JacksonMapper.ofJson().readTree(receivedData).at("/cardsV2/0/card");
        assertThat(card.at("/header/subtitle").asText(), is("Execution WARNING"));
        assertThat(receivedData, containsString(execution.getId()));
        assertThat(receivedData, not(containsString("Failed task")));
    }
}
