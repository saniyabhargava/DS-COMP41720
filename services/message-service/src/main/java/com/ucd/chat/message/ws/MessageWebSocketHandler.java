package com.ucd.chat.message.ws;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.service.MessageService;
import com.ucd.chat.message.service.PresenceSubscriber;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.*;
import org.springframework.web.util.UriComponentsBuilder;

import java.io.IOException;
import java.net.URI;
import java.util.Map;

@Component
public class MessageWebSocketHandler implements WebSocketHandler {

    // ObjectMapper with Java Time support for Instant
    private static final ObjectMapper mapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final SessionRegistry sessions = new SessionRegistry();
    private final PresenceSubscriber presence;
    private final MessageService messageService;

    public MessageWebSocketHandler(PresenceSubscriber presence, MessageService messageService) {
        this.presence = presence;
        this.messageService = messageService;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        try {
            String userId = extractUserId(session);
            if (userId == null || userId.isBlank()) {
                session.close(new CloseStatus(1008, "userId required"));
                return;
            }
            sessions.add(userId, session);
            System.out.println("[WS] connected userId=" + userId + " session=" + session.getId());

            // Push any queued messages
            try {
                messageService.pushPending(userId, json -> safeSendTo(userId, json));
            } catch (Throwable t) {
                System.out.println("[WS] pushPending error for " + userId + ": " + t.getMessage());
            }
        } catch (Throwable t) {
            System.out.println("[WS] afterConnectionEstablished failed: " + t.getMessage());
            try { session.close(CloseStatus.SERVER_ERROR); } catch (Throwable ignored) {}
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public void handleMessage(WebSocketSession session, WebSocketMessage<?> message) {
        try {
            String raw = String.valueOf(message.getPayload()).trim();
            if (!(raw.startsWith("{") || raw.startsWith("["))) {
                System.out.println("[WS] ignoring non-JSON frame: " + raw);
                return;
            }

            Map<String, Object> body = mapper.readValue(raw, Map.class);

            String senderId    = value(body.get("senderId"));
            String recipientId = value(body.get("recipientId"));
            String text        = value(body.get("message"));

            if (senderId == null || recipientId == null || text == null) {
                System.out.println("[WS] reject: missing fields in payload: " + raw);
                return;
            }

            String chatId = computeChatId(senderId, recipientId);
            boolean online = presence.isOnline(recipientId);

            Message saved = messageService.save(
                    chatId, senderId, recipientId, text, online ? "SENT" : "STORED_FOR_LATER"
            );

            if (online) {
                String json = mapper.writeValueAsString(saved);
                safeSendTo(recipientId, json);
                System.out.println("[WS] delivered " + saved.getMessageId() + " -> " + recipientId);
            } else {
                System.out.println("[WS] queued " + saved.getMessageId() + " for " + recipientId);
            }
        } catch (Throwable t) {
            System.out.println("[WS] handleMessage error: " + t.getMessage());
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        System.out.println("[WS] transport error: " + exception.getMessage());
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String userId = extractUserIdSafe(session);
        if (userId != null) sessions.remove(userId, session);
        System.out.println("[WS] closed userId=" + userId + " session=" + session.getId() + " status=" + status);
    }

    @Override public boolean supportsPartialMessages() { return false; }

    private static String computeChatId(String a, String b) {
        return (a.compareTo(b) < 0) ? a + "-" + b : b + "-" + a;
    }

    private String extractUserId(WebSocketSession session) {
        URI uri = session.getUri();
        if (uri == null) return null;
        return UriComponentsBuilder.fromUri(uri).build().getQueryParams().getFirst("userId");
    }

    private String extractUserIdSafe(WebSocketSession session) {
        try { return extractUserId(session); } catch (Throwable ignored) { return null; }
    }

    private void safeSendTo(String userId, String json) {
        for (WebSocketSession s : sessions.get(userId)) {
            try {
                if (s.isOpen()) s.sendMessage(new TextMessage(json));
            } catch (IOException e) {
                System.out.println("[WS] send failed to " + userId + " session=" + s.getId() + ": " + e.getMessage());
            }
        }
    }

    private static String value(Object o) { return (o == null) ? null : String.valueOf(o); }

    // Optional test helper for /flush
    public void flushTo(String userId) {
        try {
            messageService.pushPending(userId, json -> safeSendTo(userId, json));
            System.out.println("[WS] flushed pending -> " + userId);
        } catch (Throwable t) {
            System.out.println("[WS] flush error for " + userId + ": " + t.getMessage());
        }
    }
}
