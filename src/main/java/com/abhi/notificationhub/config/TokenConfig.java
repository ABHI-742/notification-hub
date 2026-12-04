package com.abhi.notificationhub.config;

import java.security.KeyFactory;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;

/**
 * Checks the short-lived tokens visitormanagement issues for WebSocket connections: RS256 signature,
 * expiry, issuer {@code visitormanagement} and audience {@code notification-hub}. The hub only holds
 * public keys, so it can check tokens but never mint them.
 */
@Configuration
public class TokenConfig {

	@Bean
	JwtDecoder websocketTokenDecoder(HubProperties properties) throws Exception {
		HubProperties.Tokens tokens = properties.tokens();
		NimbusJwtDecoder decoder = tokens.publicKey() != null && !tokens.publicKey().isBlank()
				? NimbusJwtDecoder.withPublicKey(parsePublicKey(tokens.publicKey())).build()
				// The key set is fetched on the first connection and cached, so the hub starts even
				// while visitormanagement is down.
				: NimbusJwtDecoder.withJwkSetUri(tokens.jwkSetUri()).jwsAlgorithm(SignatureAlgorithm.RS256).build();
		decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(JwtValidators.createDefaultWithIssuer(tokens.issuer()),
				audience(tokens.audience())));
		return decoder;
	}

	private static OAuth2TokenValidator<Jwt> audience(String audience) {
		OAuth2Error error = new OAuth2Error("invalid_token", "The token is not for " + audience, null);
		return jwt -> jwt.getAudience() != null && jwt.getAudience().contains(audience)
				? OAuth2TokenValidatorResult.success()
				: OAuth2TokenValidatorResult.failure(error);
	}

	static RSAPublicKey parsePublicKey(String pem) throws Exception {
		String base64 = pem.replace("-----BEGIN PUBLIC KEY-----", "")
			.replace("-----END PUBLIC KEY-----", "")
			.replaceAll("\\s", "");
		byte[] der = Base64.getDecoder().decode(base64);
		return (RSAPublicKey) KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(der));
	}
}
