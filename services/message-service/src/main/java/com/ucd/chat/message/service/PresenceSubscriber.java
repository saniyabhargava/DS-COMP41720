package com.ucd.chat.message.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.WebSocketClient;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Subscribes to user-presence WebSocket to keep online/offline state.
 * Also exposes small test helpers guarded by a Spring profile (see TestPresenceController).
 */
@Component
public class PresenceSubscriber implements WebSocketHandler {

    private final WebSocketClient client = new StandardWebSocketClient();
    private final ObjectMapper mapper = new ObjectMapper();
    private final Map<Long, String> presence = new ConcurrentHashMap<>();

    @Value("${presence.wsUrl:ws://localhost:8082/ws/presence}")
    private String presenceWsUrl;

    // When false, we skip connecting to the real presence WS (used in local-test profile).
    @Value("${presence.autoConnect:true}")
    private boolean autoConnect;

    @PostConstruct
    public void connect() {
        if (!autoConnect) {
            System.out.println("[Presence] autoConnect=false (test mode) – skipping WS connect");
            return;
        }
        try {
            client.doHandshake(this, presenceWsUrl).get();
            System.out.println("[Presence] Connected " + presenceWsUrl);
        } catch (Exception e) {
            System.out.println("[Presence] Connect failed, retrying: " + e.getMessage());
            Executors.newSingleThreadScheduledExecutor().schedule(this::connect, 3, TimeUnit.SECONDS);
        }
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        System.out.println("[Presence] WS established");
    }

    @Override
    @SuppressWarnings("unchecked")
    public void handleMessage(WebSocketSession session, WebSocketMessage<?> message) throws Exception {
        String payload = String.valueOf(message.getPayload());
        Map<String, Object> ev = mapper.readValue(payload, Map.class);
        Object type = ev.get("type");
        Object uid  = ev.get("userId");
        Object st   = ev.get("status");

        if ("presence_update".equals(String.valueOf(type)) && uid != null && st != null) {
            Long userId = Long.valueOf(String.valueOf(uid));
            String status = String.valueOf(st);
            presence.put(userId, status);
            System.out.println("[Presence] userId=" + userId + " status=" + status);
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        System.out.println("[Presence] error: " + exception.getMessage());
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        System.out.println("[Presence] closed: " + status);
        if (autoConnect) {
            Executors.newSingleThreadScheduledExecutor().schedule(this::connect, 2, TimeUnit.SECONDS);
        }
    }

    @Override
    public boolean supportsPartialMessages() { return false; }

    public boolean isOnline(String userIdStr) {
        if (userIdStr == null) return false;
        Long userId = Long.valueOf(userIdStr);
        return "online".equalsIgnoreCase(presence.get(userId));
    }

    // ---------- test helpers (used only by TestPresenceController) ----------

    public void setOnlineForTest(String userIdStr) {
        if (userIdStr == null) return;
        presence.put(Long.valueOf(userIdStr), "online");
    }

    public void setOfflineForTest(String userIdStr) {
        if (userIdStr == null) return;
        presence.put(Long.valueOf(userIdStr), "offline");
    }
}
