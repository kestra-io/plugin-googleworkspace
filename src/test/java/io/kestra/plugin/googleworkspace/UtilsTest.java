package io.kestra.plugin.googleworkspace;

import java.io.IOException;

import com.google.auth.oauth2.GoogleCredentials;

public class UtilsTest {
    // Shared Drive the unit-test service account can write to; a service account has no Drive storage of its own
    public static final String TEST_DRIVE_ID = "1gkUuyf7CmVjEz7QR-Hl9Xx5kdmbk5Lwo";

    // Fork PRs get no Google credentials, so tests that need them are skipped instead of failing
    public static boolean credentialsMissing() {
        try {
            GoogleCredentials.getApplicationDefault();
            return false;
        } catch (IOException e) {
            return true;
        }
    }
}
