package io.mateu.ecconsole;

import com.sun.net.httpserver.*;
import io.mateu.modux.permissions.*;
import io.mateu.modux.permissions.gateway.*;
import java.net.*;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Executors;

/**
 * For the demo only: stands for the gateway of Modux Access. Whoever enters by a port is the person of that port, with no
 * password; it writes their token and passes the request on to the console. {@code DemoGateway <console> <keys port> <port>=<person>:<grants>...}
 */
class DemoGateway {
    public static void main(String[] args) throws Exception {
        var keys = SigningKeys.ephemeral();
        var catalog = PermissionCatalog.ofClasspath().context("processes").orElseThrow();
        var jwks = com.nimbusds.jose.util.JSONObjectUtils.toJSONString(keys.jwks()).getBytes();
        var tokens = new InternalTokens(keys, "gateway", Duration.ofMinutes(1), 6000);
        serve(Integer.parseInt(args[1]), x -> {
            if (x.getRequestURI().getPath().equals("/token")) { // to start the processes of the demo in their installations
                var token = tokens.issue("booking-app", "booking-app", "eventconductor", List.of(), Map.of("processes", Map.of("v", 1, "*", PermissionBits.encode(catalog, List.of("start"))))
                    , null).getBytes();
                x.sendResponseHeaders(200, token.length); x.getResponseBody().write(token); x.close(); return;
            }
            x.getResponseHeaders().add("Content-Type", "application/json"); x.sendResponseHeaders(200, jwks.length); x.getResponseBody().write(jwks); x.close(); });
        var http = HttpClient.newHttpClient();
        for (int i = 2; i < args.length; i++) { // 8101=ana:ec:bookings/view,cancel;ec:billing/view
            var port = Integer.parseInt(args[i].substring(0, args[i].indexOf('=')));
            var who = args[i].substring(args[i].indexOf('=') + 1, args[i].indexOf(':'));
            var perm = new HashMap<String, Object>(Map.of("v", 1));
            for (var grant : args[i].substring(args[i].indexOf(':') + 1).split(";")) perm.put(grant.split("/")[0], PermissionBits.encode(catalog, List.of(grant.split("/")[1].split(","))));
            serve(port, x -> {
                var request = HttpRequest.newBuilder(URI.create(args[0] + x.getRequestURI())).method(x.getRequestMethod(), HttpRequest.BodyPublishers.ofByteArray(x.getRequestBody().readAllBytes()));
                x.getRequestHeaders().forEach((name, values) -> {
                    if (!Set.of("host", "connection", "content-length", "upgrade", "authorization", "expect", "http2-settings").contains(name.toLowerCase())) values.forEach(v -> request.header(name, v));
                });
                request.header("Authorization", "Bearer " + tokens.issue(who, who, "eventconductor", List.of(), Map.of("processes", perm), null));
                try {
                    var answer = http.send(request.build(), HttpResponse.BodyHandlers.ofInputStream());
                    answer.headers().map().forEach((name, values) -> { if (!Set.of("transfer-encoding", "content-length", "connection").contains(name.toLowerCase())) x.getResponseHeaders().put(name, values); });
                    x.sendResponseHeaders(answer.statusCode(), 0); answer.body().transferTo(x.getResponseBody());
                } catch (InterruptedException e) { Thread.currentThread().interrupt(); } finally { x.close(); }
            });
        }
        Thread.currentThread().join();
    }
    private static void serve(int port, HttpHandler handler) throws Exception {
        var s = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        s.setExecutor(Executors.newVirtualThreadPerTaskExecutor()); s.createContext("/", handler); s.start();
    }
}
