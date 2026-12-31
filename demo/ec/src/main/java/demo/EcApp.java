package demo;
import io.mateu.modux.permissions.*;
import io.mateu.workflow.security.*;
import java.util.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpMethod;
import org.springframework.security.authorization.*;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.intercept.RequestAuthorizationContext;

/** An EC that takes its permissions from Modux Access: only the grants for itself, ec:NAME, or for all. */
@io.mateu.workflow.autoconfigure.WorkflowEmbeddedApplication
@org.springframework.boot.persistence.autoconfigure.EntityScan("io.mateu.workflow")
@org.springframework.data.jpa.repository.config.EnableJpaRepositories("io.mateu.workflow")
@org.springframework.scheduling.annotation.EnableScheduling
public class EcApp {
    public static void main(String[] a) { SpringApplication.run(EcApp.class, a); }

    @Bean SecurityFilterChain api(HttpSecurity http, PermissionCheck permissions, @Value("${ec.name}") String ec, @Value("${ec.jwks}") String jwks) throws Exception {
        http.csrf(c -> c.disable()).sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .oauth2ResourceServer(o -> o.jwt(j -> j.decoder(InternalTokenDecoder.of(jwks, "gateway", "eventconductor"))))
            .authorizeHttpRequests(r -> {
                r.dispatcherTypeMatchers(jakarta.servlet.DispatcherType.ERROR).permitAll(); // a 404 stays a 404
                var p = "/workflow/api/processes";
                r.requestMatchers(HttpMethod.GET, p, p + "/*", p + "/*/steps", p + "/*/logs").access(may(permissions, ec, "view"));
                r.requestMatchers(HttpMethod.POST, p).access(may(permissions, ec, "start"));
                for (var op : List.of("cancel", "pause", "resume", "retry", "restart"))
                    r.requestMatchers(HttpMethod.POST, p + "/*/" + op).access(may(permissions, ec, op));
                r.anyRequest().denyAll();
            });
        return http.build();
    }

    static AuthorizationManager<RequestAuthorizationContext> may(PermissionCheck permissions, String ec, String what) {
        return (who, request) -> new AuthorizationDecision(permissions.has(who.get(), "processes", what, "ec:" + ec));
    }
}
