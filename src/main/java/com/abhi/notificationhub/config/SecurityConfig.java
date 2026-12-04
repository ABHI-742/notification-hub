package com.abhi.notificationhub.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.HttpStatusEntryPoint;

/**
 * <ul>
 * <li>{@code /admin/**}: HTTP Basic with the admin account.</li>
 * <li>{@code /ws}: open at the HTTP level; the STOMP CONNECT frame carries the token
 * (StompAuthInterceptor), because browsers cannot set headers on a WebSocket handshake.</li>
 * <li>Probes and the demo page are public; Prometheus metrics only on the management port.</li>
 * <li>Everything else is denied.</li>
 * </ul>
 */
@Configuration
public class SecurityConfig {

	@Value("${management.server.port:-1}")
	private int managementPort;

	@Bean
	SecurityFilterChain securityFilterChain(HttpSecurity http) throws Exception {
		http
			// Stateless API with Basic auth and no cookies, so there is no session for CSRF to ride on.
			.csrf(csrf -> csrf.disable())
			.sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
			.authorizeHttpRequests(auth -> auth
				.requestMatchers("/livez", "/readyz", "/actuator/health", "/actuator/health/**", "/error").permitAll()
				.requestMatchers(request -> request.getLocalPort() == managementPort
						&& request.getRequestURI().equals("/actuator/prometheus")).permitAll()
				.requestMatchers("/ws", "/ws/**", "/", "/demo.html", "/demo.js").permitAll()
				.requestMatchers("/admin/**").hasRole("ADMIN")
				.anyRequest().denyAll())
			.httpBasic(Customizer.withDefaults())
			.exceptionHandling(errors -> errors.authenticationEntryPoint(new HttpStatusEntryPoint(HttpStatus.UNAUTHORIZED)));
		return http.build();
	}

	@Bean
	PasswordEncoder passwordEncoder() {
		return PasswordEncoderFactories.createDelegatingPasswordEncoder();
	}

	@Bean
	InMemoryUserDetailsManager users(HubProperties properties, PasswordEncoder encoder) {
		InMemoryUserDetailsManager users = new InMemoryUserDetailsManager();
		HubProperties.Admin admin = properties.admin();
		if (admin.password() != null && !admin.password().isBlank()) {
			users.createUser(User.withUsername(admin.username())
				.password(encoder.encode(admin.password()))
				.roles("ADMIN")
				.build());
		}
		return users;
	}
}
