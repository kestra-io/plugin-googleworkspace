package io.kestra.plugin.googleworkspace;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.http.HttpHost;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.protocol.HttpClientContext;
import org.junit.jupiter.api.Test;

import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.json.gson.GsonFactory;
import com.google.api.services.drive.Drive;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.auth.oauth2.UserCredentials;
import com.sun.net.httpserver.HttpServer;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class GoogleHttpTransportsTest {
    private static final String EXPECTED_AUTH = "Basic " + Base64.getEncoder().encodeToString("kestra:s3cret".getBytes(StandardCharsets.UTF_8));

    @Inject
    private RunContextFactory runContextFactory;

    private static ProxyConfiguration httpProxy(int port, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port))
            .username(Property.ofValue("kestra"))
            .password(Property.ofValue(password))
            .build();
    }

    private static Drive drive(HttpTransport transport, String rootUrl) {
        return new Drive.Builder(transport, GsonFactory.getDefaultInstance(), null)
            .setRootUrl(rootUrl)
            .setApplicationName("Kestra")
            .build();
    }

    /** Plain HTTP proxy that answers 407 until the right Proxy-Authorization arrives, and records "METHOD uri" of authenticated requests. */
    private static HttpServer authenticatedProxy(List<String> authenticated) throws IOException {
        var proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        proxy.createContext("/", exchange ->
        {
            exchange.getRequestBody().readAllBytes();
            if (!EXPECTED_AUTH.equals(exchange.getRequestHeaders().getFirst("Proxy-Authorization"))) {
                exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"x\"");
                exchange.sendResponseHeaders(407, -1);
            } else {
                authenticated.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
                var bytes = "{\"files\":[]}".getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
            exchange.close();
        });
        proxy.start();
        return proxy;
    }

    @Test
    void noProxyKeepsTheDefaultTransportAndCallsDirectly() throws Exception {
        var seen = new CopyOnWriteArrayList<String>();
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange ->
        {
            seen.add(exchange.getRequestURI().toString());
            var bytes = "{\"files\":[]}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();

        try {
            var runContext = runContextFactory.of(Map.of());
            for (var proxy : new ProxyConfiguration[] {
                null,
                ProxyConfiguration.builder().build(),
                ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.HTTP)).address(Property.ofValue(" ")).build(),
                ProxyConfiguration.builder().type(Property.ofValue(Proxy.Type.DIRECT)).address(Property.ofValue("127.0.0.1")).build()
            }) {
                var transport = GoogleHttpTransports.transport(runContext, proxy);
                assertThat(transport, instanceOf(NetHttpTransport.class));
            }

            var transport = GoogleHttpTransports.transport(runContext, null);
            drive(transport, "http://127.0.0.1:" + server.getAddress().getPort() + "/").files().list().execute();
            assertThat(seen.size(), is(1));
        } finally {
            server.stop(0);
        }
    }

    @Test
    void sendsAuthenticatedRequestsThroughAnHttpProxy() throws Exception {
        var authenticated = new CopyOnWriteArrayList<String>();
        var proxy = authenticatedProxy(authenticated);

        try {
            var transport = GoogleHttpTransports.transport(runContextFactory.of(Map.of()), httpProxy(proxy.getAddress().getPort(), "s3cret"));
            var files = drive(transport, "http://drive.example.test/").files().list().execute();

            assertThat(files.getFiles().isEmpty(), is(true));
            assertThat(authenticated.size(), is(1));
            assertThat(authenticated.getFirst(), containsString("http://drive.example.test/drive/v3/files"));
        } finally {
            proxy.stop(0);
        }
    }

    @Test
    void wrongPasswordFailsWithProxyAuthenticationRequired() throws Exception {
        var authenticated = new CopyOnWriteArrayList<String>();
        var proxy = authenticatedProxy(authenticated);

        try {
            var transport = GoogleHttpTransports.transport(runContextFactory.of(Map.of()), httpProxy(proxy.getAddress().getPort(), "wrong"));
            var exception = assertThrows(HttpResponseException.class, () -> drive(transport, "http://drive.example.test/").files().list().execute());

            assertThat(exception.getStatusCode(), is(407));
            assertThat(exception.getMessage(), not(containsString("wrong")));
            assertThat(authenticated.isEmpty(), is(true));
        } finally {
            proxy.stop(0);
        }
    }

    @Test
    void authenticatesTheConnectTunnelUsedForHttpsEndpoints() throws Exception {
        try (var proxy = new ConnectProxy()) {
            var transport = GoogleHttpTransports.transport(runContextFactory.of(Map.of()), httpProxy(proxy.port(), "s3cret"));
            assertThrows(IOException.class, () -> drive(transport, "https://www.googleapis.com/").files().list().execute());

            proxy.assertAuthenticatedConnect("www.googleapis.com:443");
        }
    }

    /** Token endpoints are HTTPS, so the 407 is answered on the CONNECT tunnel before any request body is sent. */
    @Test
    void serviceAccountTokenRequestUsesTheProxy() throws Exception {
        try (var proxy = new ConnectProxy()) {
            var generator = KeyPairGenerator.getInstance("RSA");
            generator.initialize(2048);
            var key = (RSAPrivateKey) generator.generateKeyPair().getPrivate();

            var transport = GoogleHttpTransports.transport(runContextFactory.of(Map.of()), httpProxy(proxy.port(), "s3cret"));
            var credentials = ServiceAccountCredentials.newBuilder()
                .setClientEmail("kestra@example.iam.gserviceaccount.com")
                .setPrivateKey(key)
                .setPrivateKeyId("key-id")
                .setScopes(List.of("https://www.googleapis.com/auth/drive"))
                .setHttpTransportFactory(GoogleHttpTransports.factory(transport))
                .build();

            assertThrows(IOException.class, credentials::refreshAccessToken);

            proxy.assertAuthenticatedConnect("oauth2.googleapis.com:443");
        }
    }

    @Test
    void userCredentialsTokenRequestUsesTheProxy() throws Exception {
        try (var proxy = new ConnectProxy()) {
            var transport = GoogleHttpTransports.transport(runContextFactory.of(Map.of()), httpProxy(proxy.port(), "s3cret"));
            var credentials = UserCredentials.newBuilder()
                .setClientId("client")
                .setClientSecret("secret")
                .setRefreshToken("refresh")
                .setHttpTransportFactory(GoogleHttpTransports.factory(transport))
                .build();

            assertThrows(IOException.class, credentials::refreshAccessToken);

            proxy.assertAuthenticatedConnect("oauth2.googleapis.com:443");
        }
    }

    /** Raw proxy: the JDK HttpServer cannot handle CONNECT. Answers 407 until the right Proxy-Authorization arrives, then drops the tunnel. */
    private static final class ConnectProxy implements AutoCloseable {
        private final ServerSocket server;
        private final AtomicReference<String> auth = new AtomicReference<>();
        private final AtomicReference<String> target = new AtomicReference<>();
        private final CountDownLatch latch = new CountDownLatch(1);

        ConnectProxy() throws IOException {
            this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
            var acceptor = new Thread(() ->
            {
                while (!server.isClosed()) {
                    try {
                        var socket = server.accept();
                        var worker = new Thread(() -> serve(socket));
                        worker.setDaemon(true);
                        worker.start();
                    } catch (IOException e) {
                        return;
                    }
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();
        }

        int port() {
            return server.getLocalPort();
        }

        void assertAuthenticatedConnect(String expectedTarget) throws InterruptedException {
            assertThat(latch.await(10, TimeUnit.SECONDS), is(true));
            assertThat(target.get(), is(expectedTarget));
            assertThat(auth.get(), is(EXPECTED_AUTH));
        }

        private void serve(Socket socket) {
            try (socket) {
                var in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
                var out = socket.getOutputStream();
                while (true) {
                    var requestLine = in.readLine();
                    if (requestLine == null) {
                        return;
                    }
                    String header;
                    String proxyAuth = null;
                    while ((header = in.readLine()) != null && !header.isEmpty()) {
                        if (header.regionMatches(true, 0, "Proxy-Authorization:", 0, 20)) {
                            proxyAuth = header.substring(20).trim();
                        }
                    }
                    if (EXPECTED_AUTH.equals(proxyAuth)) {
                        target.set(requestLine.split(" ")[1]);
                        auth.set(proxyAuth);
                        latch.countDown();
                        return;
                    }
                    out.write("HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm=\"x\"\r\nContent-Length: 0\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1));
                    out.flush();
                }
            } catch (IOException ignored) {
                // the client closes the tunnel once the test is done
            }
        }

        @Override
        public void close() throws IOException {
            server.close();
        }
    }

    @Test
    void metadataHostsBypassTheProxy() throws Exception {
        var planner = new GoogleHttpTransports.MetadataBypassRoutePlanner(new HttpHost("proxy.example.test", 3128), "metadata.local:8080");

        for (var host : List.of("169.254.169.254", "metadata.google.internal", "METADATA.local")) {
            var route = planner.determineRoute(new HttpHost(host, 80), new HttpGet("/"), HttpClientContext.create());
            assertThat(host, route.getProxyHost(), is(nullValue()));
        }

        var route = planner.determineRoute(new HttpHost("www.googleapis.com", 443, "https"), new HttpGet("/"), HttpClientContext.create());
        assertThat(route.getProxyHost(), is(notNullValue()));
        assertThat(route.getProxyHost().getHostName(), is("proxy.example.test"));

        assertThat(GoogleHttpTransports.isMetadataHost("169.254.169.254", null), is(true));
        assertThat(GoogleHttpTransports.isMetadataHost("metadata.google.internal", null), is(true));
        assertThat(GoogleHttpTransports.isMetadataHost("metadata.local", "metadata.local:8080"), is(true));
        assertThat(GoogleHttpTransports.isMetadataHost("www.googleapis.com", "metadata.local:8080"), is(false));
        assertThat(GoogleHttpTransports.isMetadataHost("www.googleapis.com", null), is(false));
    }

    @Test
    void socksProxyBuildsAnUnauthenticatedTransportAndRejectsCredentials() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var socks = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.SOCKS))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(1080))
            .build();

        assertThat(GoogleHttpTransports.transport(runContext, socks), instanceOf(NetHttpTransport.class));

        var withCredentials = socks.toBuilder()
            .username(Property.ofValue("kestra"))
            .password(Property.ofValue("s3cret"))
            .build();
        var exception = assertThrows(IllegalArgumentException.class, () -> GoogleHttpTransports.transport(runContext, withCredentials));
        assertThat(exception.getMessage(), containsString("SOCKS proxy authentication is not supported"));
        assertThat(exception.getMessage(), not(containsString("s3cret")));
    }

    @Test
    void invalidProxyConfigurationFailsWithAClearMessage() {
        var runContext = runContextFactory.of(Map.of());

        var noPort = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .build();
        assertThat(assertThrows(IllegalArgumentException.class, () -> GoogleHttpTransports.transport(runContext, noPort)).getMessage(), containsString("proxy.port"));

        var usernameOnly = noPort.toBuilder().port(Property.ofValue(3128)).username(Property.ofValue("kestra")).build();
        assertThat(assertThrows(IllegalArgumentException.class, () -> GoogleHttpTransports.transport(runContext, usernameOnly)).getMessage(), containsString("together"));

        var passwordOnly = noPort.toBuilder().port(Property.ofValue(3128)).password(Property.ofValue("s3cret")).build();
        var exception = assertThrows(IllegalArgumentException.class, () -> GoogleHttpTransports.transport(runContext, passwordOnly));
        assertThat(exception.getMessage(), containsString("together"));
        assertThat(exception.getMessage(), not(containsString("s3cret")));
    }
}
