package io.kestra.plugin.googleworkspace;

import java.io.IOException;

import com.google.auth.oauth2.GoogleCredentials;

public class UtilsTest {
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
