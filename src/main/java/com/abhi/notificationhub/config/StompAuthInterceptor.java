package com.abhi.notificationhub.config;

import java.security.Principal;

import org.springframework.messaging.Message;
import org.springframework.messaging.MessageChannel;
import org.springframework.messaging.MessageDeliveryException;
import org.springframework.messaging.simp.stomp.StompCommand;
import org.springframework.messaging.simp.stomp.StompHeaderAccessor;
import org.springframework.messaging.support.ChannelInterceptor;
import org.springframework.messaging.support.MessageHeaderAccessor;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtException;
import org.springframework.stereotype.Component;

import com.abhi.notificationhub.channel.PushFanout;
import com.abhi.notificationhub.routing.Router;

/**
 * Authenticates WebSocket clients and limits what they can subscribe to.
 *
 * <ul>
 * <li>CONNECT must carry {@code Authorization: Bearer <token>} from visitormanagement. A resident's
 * token makes the session user {@code flat:<flatId>}, a gatekeeper's {@code gatekeeper:<userId>}.</li>
 * <li>SUBSCRIBE is allowed only to {@code /user/queue/notifications}, which Spring resolves to the
 * session's own user. There is no destination a client can name to read another flat's messages.</li>
 * <li>SEND is refused: clients only listen.</li>
 * </ul>
 */
@Component
public class StompAuthInterceptor implements ChannelInterceptor {

	public static final String SUBSCRIPTION = "/user" + PushFanout.DESTINATION;

	private final JwtDecoder tokens;

	public StompAuthInterceptor(JwtDecoder tokens) {
		this.tokens = tokens;
	}

	@Override
	public Message<?> preSend(Message<?> message, MessageChannel channel) {
		StompHeaderAccessor accessor = MessageHeaderAccessor.getAccessor(message, StompHeaderAccessor.class);
		if (accessor == null || accessor.getCommand() == null) {
			return message;
		}
		StompCommand command = accessor.getCommand();
		if (command == StompCommand.CONNECT) {
			accessor.setUser(authenticate(accessor.getFirstNativeHeader("Authorization")));
		}
		else if (command == StompCommand.SUBSCRIBE) {
			if (accessor.getUser() == null || !SUBSCRIPTION.equals(accessor.getDestination())) {
				throw new MessageDeliveryException("Only " + SUBSCRIPTION + " can be subscribed to");
			}
		}
		else if (command == StompCommand.SEND) {
			throw new MessageDeliveryException("Clients cannot send messages");
		}
		return message;
	}

	private Principal authenticate(String authorization) {
		if (authorization == null || !authorization.startsWith("Bearer ")) {
			throw new MessageDeliveryException("A bearer token is required");
		}
		Jwt jwt;
		try {
			jwt = tokens.decode(authorization.substring("Bearer ".length()).trim());
		}
		catch (JwtException e) {
			throw new MessageDeliveryException("Invalid token: " + e.getMessage());
		}
		String role = jwt.getClaimAsString("role");
		if ("RESIDENT".equals(role)) {
			Object flatId = jwt.getClaim("flatId");
			if (!(flatId instanceof Number number)) {
				throw new MessageDeliveryException("A resident token needs a flatId");
			}
			return new HubPrincipal(Router.flat(number.longValue()));
		}
		if ("GATEKEEPER".equals(role)) {
			return new HubPrincipal(Router.gatekeeper(Long.parseLong(jwt.getSubject())));
		}
		throw new MessageDeliveryException("Tokens for role " + role + " cannot receive notifications");
	}

	/** The WebSocket session's user, which is what {@code convertAndSendToUser} addresses. */
	public record HubPrincipal(String name) implements Principal {

		@Override
		public String getName() {
			return name;
		}
	}
}
