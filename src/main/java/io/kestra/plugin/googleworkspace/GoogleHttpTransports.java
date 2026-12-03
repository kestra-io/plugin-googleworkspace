package io.kestra.plugin.googleworkspace;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URL;
import java.security.GeneralSecurityException;
import java.util.Locale;
import java.util.Set;

import org.apache.http.HttpException;
import org.apache.http.HttpHost;
import org.apache.http.HttpRequest;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.conn.DefaultProxyRoutePlanner;
import org.apache.http.protocol.HttpContext;

import com.google.api.client.googleapis.GoogleUtils;
import com.google.api.client.googleapis.javanet.GoogleNetHttpTransport;
import com.google.api.client.googleapis.services.AbstractGoogleClient;
import com.google.api.client.http.HttpTransport;
import com.google.api.client.http.apache.v2.ApacheHttpTransport;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.auth.http.HttpTransportFactory;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.runners.RunContext;

public final class GoogleHttpTransports {
    private static final Set<String> METADATA_HOSTS = Set.of("169.254.169.254", "metadata.google.internal");

    private GoogleHttpTransports() {
    }

    public static HttpTransport transport(RunContext runContext, ProxyConfiguration proxy) throws GeneralSecurityException, IOException, IllegalVariableEvaluationException {
        if (proxy == null) {
            return GoogleNetHttpTransport.newTrustedTransport();
        }

        var rAddress = runContext.render(proxy.getAddress()).as(String.class).filter(a -> !a.isBlank()).orElse(null);
        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        if (rAddress == null || rType == Proxy.Type.DIRECT) {
            return GoogleNetHttpTransport.newTrustedTransport();
        }

        var rPort = runContext.render(proxy.getPort()).as(Integer.class)
            .orElseThrow(() -> new IllegalArgumentException("proxy.port is required when proxy.address is set"));
        var rUsername = runContext.render(proxy.getUsername()).as(String.class).filter(u -> !u.isBlank()).orElse(null);
        var rPassword = runContext.render(proxy.getPassword()).as(String.class).filter(p -> !p.isEmpty()).orElse(null);

        if ((rUsername == null) != (rPassword == null)) {
            throw new IllegalArgumentException("proxy.username and proxy.password must be set together");
        }

        runContext.logger().debug("Using {} proxy {}:{}", rType, rAddress, rPort);

        if (rType == Proxy.Type.SOCKS) {
            if (rUsername != null) {
                throw new IllegalArgumentException("SOCKS proxy authentication is not supported: remove proxy.username and proxy.password or use proxy.type HTTP");
            }
            return socksTransport(new Proxy(Proxy.Type.SOCKS, new InetSocketAddress(rAddress, rPort)));
        }

        return httpTransport(rAddress, rPort, rUsername, rPassword);
    }

    public static HttpTransportFactory factory(HttpTransport transport) {
        return () -> transport;
    }

    public static void shutdown(AbstractGoogleClient client) {
        var requestFactory = client == null ? null : client.getRequestFactory();
        shutdown(requestFactory == null ? null : requestFactory.getTransport());
    }

    public static void shutdown(HttpTransport transport) {
        if (transport == null) {
            return;
        }

        try {
            transport.shutdown();
        } catch (IOException ignored) {
            // closing pooled sockets is best effort
        }
    }

    private static HttpTransport httpTransport(String address, int port, String username, String password) {
        var proxyHost = new HttpHost(address, port);
        var builder = ApacheHttpTransport.newDefaultHttpClientBuilder()
            .setRoutePlanner(new MetadataBypassRoutePlanner(proxyHost));

        if (username != null) {
            var credentials = new BasicCredentialsProvider();
            credentials.setCredentials(new AuthScope(address, port), new UsernamePasswordCredentials(username, password));
            builder.setDefaultCredentialsProvider(credentials);
        }

        return new ApacheHttpTransport(builder.build());
    }

    private static HttpTransport socksTransport(Proxy proxy) throws GeneralSecurityException, IOException {
        return new NetHttpTransport.Builder()
            .trustCertificates(GoogleUtils.getCertificateTrustStore())
            .setConnectionFactory(url -> openConnection(url, proxy))
            .build();
    }

    static HttpURLConnection openConnection(URL url, Proxy proxy) throws IOException {
        var selected = isMetadataHost(url.getHost()) ? Proxy.NO_PROXY : proxy;
        return (HttpURLConnection) url.openConnection(selected);
    }

    static boolean isMetadataHost(String host) {
        return isMetadataHost(host, System.getenv("GCE_METADATA_HOST"));
    }

    static boolean isMetadataHost(String host, String gceMetadataHost) {
        if (host == null) {
            return false;
        }

        var normalized = host.toLowerCase(Locale.ROOT);
        if (METADATA_HOSTS.contains(normalized)) {
            return true;
        }

        if (gceMetadataHost == null || gceMetadataHost.isBlank()) {
            return false;
        }

        var envHost = gceMetadataHost.trim().toLowerCase(Locale.ROOT);
        var portIndex = envHost.lastIndexOf(':');
        if (portIndex > 0 && envHost.indexOf(':') == portIndex) {
            envHost = envHost.substring(0, portIndex);
        }
        return normalized.equals(envHost);
    }

    static class MetadataBypassRoutePlanner extends DefaultProxyRoutePlanner {
        private final String gceMetadataHost;

        MetadataBypassRoutePlanner(HttpHost proxy) {
            this(proxy, System.getenv("GCE_METADATA_HOST"));
        }

        MetadataBypassRoutePlanner(HttpHost proxy, String gceMetadataHost) {
            super(proxy);
            this.gceMetadataHost = gceMetadataHost;
        }

        @Override
        protected HttpHost determineProxy(HttpHost target, HttpRequest request, HttpContext context) throws HttpException {
            return isMetadataHost(target.getHostName(), gceMetadataHost) ? null : super.determineProxy(target, request, context);
        }
    }
}
