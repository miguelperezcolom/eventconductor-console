package io.mateu.ecconsole;

import io.mateu.modux.permissions.InternalTokenDecoder;
import org.springframework.context.annotation.*;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.web.SecurityFilterChain;

/** Only with a token of the gateway of Modux Access. There is no session, and so nothing a third page could make use of. */
@Configuration
class Security {
    @Bean JwtDecoder tokens(ConsoleProperties p) { return InternalTokenDecoder.of(p.access().jwkSetUri(), p.access().issuer(), p.access().audience()); }

    @Bean SecurityFilterChain chain(HttpSecurity http) throws Exception {
        return http.csrf(c -> c.disable()).sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .oauth2ResourceServer(o -> o.jwt(j -> {}))
            .authorizeHttpRequests(r -> r.dispatcherTypeMatchers(jakarta.servlet.DispatcherType.ERROR).permitAll()
                .requestMatchers("/actuator/health/**", "/actuator/prometheus").permitAll().anyRequest().authenticated()).build();
    }
}
