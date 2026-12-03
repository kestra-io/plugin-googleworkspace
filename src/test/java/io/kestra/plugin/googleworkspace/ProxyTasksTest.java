package io.kestra.plugin.googleworkspace;

import java.io.IOException;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.googleworkspace.drive.FileCreatedTrigger;
import io.kestra.plugin.googleworkspace.drive.List;
import io.kestra.plugin.googleworkspace.sheets.DeleteSpreadsheet;

import jakarta.inject.Inject;

import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ProxyTasksTest {
    @Inject
    private RunContextFactory runContextFactory;

    private static String serviceAccountKey() throws Exception {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        var pem = Base64.getMimeEncoder(64, "\n".getBytes()).encodeToString(generator.generateKeyPair().getPrivate().getEncoded());
        var privateKey = "-----BEGIN PRIVATE KEY-----\n" + pem + "\n-----END PRIVATE KEY-----\n";

        return JacksonMapper.ofJson().writeValueAsString(Map.of(
            "type", "service_account",
            "client_id", "1234",
            "client_email", "kestra@example.iam.gserviceaccount.com",
            "private_key_id", "key-id",
            "private_key", privateKey
        ));
    }

    @Test
    void driveTaskTokenRequestUsesTheProxy() throws Exception {
        try (var proxy = new ConnectProxy()) {
            var task = List.builder()
                .id(IdUtils.create())
                .type(List.class.getName())
                .serviceAccount(Property.ofValue(serviceAccountKey()))
                .proxy(ConnectProxy.httpProxy(proxy.port(), "s3cret"))
                .build();

            assertThrows(IOException.class, () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

            proxy.assertAuthenticatedConnect("oauth2.googleapis.com:443");
        }
    }

    @Test
    void driveTriggerTokenRequestUsesTheProxy() throws Exception {
        try (var proxy = new ConnectProxy()) {
            var trigger = FileCreatedTrigger.builder()
                .id(IdUtils.create())
                .type(FileCreatedTrigger.class.getName())
                .interval(Duration.ofMinutes(1))
                .serviceAccount(Property.ofValue(serviceAccountKey()))
                .proxy(ConnectProxy.httpProxy(proxy.port(), "s3cret"))
                .build();
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);

            assertThrows(IOException.class, () -> trigger.evaluate(context.getKey(), context.getValue()));

            proxy.assertAuthenticatedConnect("oauth2.googleapis.com:443");
        }
    }

    @Test
    void deleteSpreadsheetUsesTheProxy() throws Exception {
        try (var proxy = new ConnectProxy()) {
            var task = DeleteSpreadsheet.builder()
                .id(IdUtils.create())
                .type(DeleteSpreadsheet.class.getName())
                .serviceAccount(Property.ofValue(serviceAccountKey()))
                .spreadsheetId(Property.ofValue("spreadsheet-id"))
                .proxy(ConnectProxy.httpProxy(proxy.port(), "s3cret"))
                .build();

            assertThrows(IOException.class, () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, Map.of())));

            proxy.assertAuthenticatedConnect("oauth2.googleapis.com:443");
        }
    }
}
