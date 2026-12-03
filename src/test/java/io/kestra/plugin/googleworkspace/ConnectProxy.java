package io.kestra.plugin.googleworkspace;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.property.Property;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

/** Raw proxy: the JDK HttpServer cannot handle CONNECT. Answers 407 until the right Proxy-Authorization arrives, then drops the tunnel. */
public final class ConnectProxy implements AutoCloseable {
    public static final String EXPECTED_AUTH = "Basic " + Base64.getEncoder().encodeToString("kestra:s3cret".getBytes(StandardCharsets.UTF_8));

    public static ProxyConfiguration httpProxy(int port, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port))
            .username(Property.ofValue("kestra"))
            .password(Property.ofValue(password))
            .build();
    }

    private final ServerSocket server;
    private final AtomicReference<String> auth = new AtomicReference<>();
    private final AtomicReference<String> target = new AtomicReference<>();
    private final CountDownLatch latch = new CountDownLatch(1);

    public ConnectProxy() throws IOException {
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

    public int port() {
        return server.getLocalPort();
    }

    public void assertAuthenticatedConnect(String expectedTarget) throws InterruptedException {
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
