package com.example.chatgateway.presence;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.WebSocketHandler;
import org.springframework.web.socket.WebSocketMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.WebSocketClient;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;

import com.example.chatgateway.service.GatewayService;
import com.fasterxml.jackson.databind.ObjectMapper;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

@Component
public class PresenceSubscriber {

    private static final Logger log = LoggerFactory.getLogger(PresenceSubscriber.class);

    private final GatewayService gatewayService;       // Service layer for fetching pending messages
    private final SimpMessagingTemplate messagingTemplate; // For sending WebSocket messages to clients
    private final WebSocketClient client = new StandardWebSocketClient(); // Standard WebSocket client
    private final ObjectMapper mapper = new ObjectMapper(); // JSON serializer/deserializer

    // private final String wsUrl = "ws://localhost:8082/ws/presence";
    // kubernetes cluster connection
    private final String wsUrl = "ws://user-presence-service:8082/ws/presence";

    // single scheduled executor for reconnects
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
    private final AtomicInteger reconnectAttempt = new AtomicInteger(0);
    private final int MAX_BACKOFF_SECONDS = 60;

    public PresenceSubscriber(GatewayService gatewayService,
                              SimpMessagingTemplate messagingTemplate) {
        this.gatewayService = gatewayService;
        this.messagingTemplate = messagingTemplate;
    }

    @PostConstruct
    public void connect() {
        doConnect();
    }

    @PreDestroy
    public void shutdown() {
        try {
            scheduler.shutdownNow();
        } catch (Exception ignored) {}
    }

    private void doConnect() {
        try {
            client.execute(new WebSocketHandler() {

                @Override
                public void afterConnectionEstablished(WebSocketSession session) {
                    log.info("[PresenceSubscriber] Connected to UserService WS");
                    reconnectAttempt.set(0); // reset backoff
                }

                @Override
                public void handleMessage(WebSocketSession session, WebSocketMessage<?> message) throws Exception {
                    // Parse incoming JSON message from user-presence service
                    Map<String, Object> event = mapper.readValue(message.getPayload().toString(), Map.class);
                    String status = (String) event.get("status");
                    String userId = String.valueOf(event.get("userId"));
                    // If user is online, and if there is pending messages, send them
                    if ("online".equalsIgnoreCase(status)) {
                        List<Map<String, Object>> pending = gatewayService.fetchPendingMessages(userId);

                        if (!pending.isEmpty()) {
                            pending.forEach(msgMap -> {
                                // Extract sender and content with multiple fallback keys
                                String sender = first(msgMap, "sender","from","senderId","fromId","source");
                                String content = first(msgMap, "content","message","text","body");

                                Map<String, Object> clientPayload = Map.of(
                                    "sender", sender != null ? sender : "unknown",
                                    "content", content != null ? content : "",
                                    "status", "SENT"
                                );
                                // Send pending message to user's WebSocket queue
                                messagingTemplate.convertAndSend("/queue/messages-" + userId, clientPayload);
                            });
                        }
                    }
                }

                @Override
                public void handleTransportError(WebSocketSession session, Throwable exception) {
                    log.warn("[PresenceSubscriber] Transport error: {}", exception.getMessage(), exception);
                }

                @Override
                public void afterConnectionClosed(WebSocketSession session, CloseStatus closeStatus) {
                    log.info("[PresenceSubscriber] WS closed: {}. Scheduling reconnect", closeStatus);
                    scheduleReconnect();
                }

                @Override
                public boolean supportsPartialMessages() { return false; }

            }, wsUrl).get();// Wait for connection to complete
        } catch (Exception e) {
            log.warn("[PresenceSubscriber] Initial connect failed: {}. Scheduling reconnect", e.toString());
            scheduleReconnect();
        }
    }
    //Schedule a reconnect attempt using exponential backoff
    private void scheduleReconnect() {
        int attempt = reconnectAttempt.incrementAndGet();
        long delay = Math.min((1L << Math.min(attempt, 6)) , MAX_BACKOFF_SECONDS); // exponential capped at MAX_BACKOFF_SECONDS
        log.info("[PresenceSubscriber] Scheduling reconnect attempt {} in {}s", attempt, delay);
        scheduler.schedule(this::doConnect, delay, TimeUnit.SECONDS);
    }
    //Helper method to fetch the first non-empty value from multiple possible keys in a map
    private String first(Map<String, Object> map, String... keys) {
        for (String k : keys) {
            Object v = map.get(k);
            if (v != null) {
                String s = String.valueOf(v).trim();
                if (!s.isEmpty()) return s;
            }
        }
        return null;
    }
}