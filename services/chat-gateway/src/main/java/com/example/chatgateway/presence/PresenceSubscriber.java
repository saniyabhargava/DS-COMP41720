package com.example.chatgateway.presence;

import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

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

@Component
public class PresenceSubscriber {

    private final GatewayService gatewayService;
    private final SimpMessagingTemplate messagingTemplate;
    private final WebSocketClient client = new StandardWebSocketClient();
    private final ObjectMapper mapper = new ObjectMapper();
    // private final String wsUrl = "ws://localhost:8082/ws/presence";

    // kubernetes cluster connection
    private final String wsUrl = "ws://user-presence-service:8082/ws/presence";

    public PresenceSubscriber(GatewayService gatewayService,
                              SimpMessagingTemplate messagingTemplate) {
        this.gatewayService = gatewayService;
        this.messagingTemplate = messagingTemplate;
    }

    @PostConstruct
    public void connect() {
        doConnect();
    }

    private void doConnect() {
        try {
            client.execute(new WebSocketHandler() {

                @Override
                public void afterConnectionEstablished(WebSocketSession session) {
                    System.out.println("[PresenceSubscriber] Connected to UserService WS");
                }

                @Override
                public void handleMessage(WebSocketSession session, WebSocketMessage<?> message) throws Exception {
                    Map<String, Object> event = mapper.readValue(message.getPayload().toString(), Map.class);

                    String status = (String) event.get("status");
                    String userId = String.valueOf(event.get("userId"));

                    if ("online".equalsIgnoreCase(status)) {
                        List<Map<String, Object>> pending = gatewayService.fetchPendingMessages(userId);

                        if (!pending.isEmpty()) {
                            pending.forEach(msgMap -> {
                                String sender = first(msgMap, "sender","from","senderId","fromId","source");
                                String content = first(msgMap, "content","message","text","body");

                                Map<String, Object> clientPayload = Map.of(
                                    "sender", sender != null ? sender : "unknown",
                                    "content", content != null ? content : "",
                                    "status", "SENT"
                                );

                                messagingTemplate.convertAndSend("/queue/messages-" + userId, clientPayload);
                            });
                        }
                    }
                }

                @Override
                public void handleTransportError(WebSocketSession session, Throwable exception) {
                    System.out.println("[PresenceSubscriber] Transport error: " + exception.getMessage());
                }

                @Override
                public void afterConnectionClosed(WebSocketSession session, CloseStatus closeStatus) {
                    Executors.newSingleThreadScheduledExecutor()
                             .schedule(PresenceSubscriber.this::doConnect, 3, TimeUnit.SECONDS);
                }

                @Override
                public boolean supportsPartialMessages() { return false; }

            }, wsUrl).get();
        } catch (Exception e) {
            Executors.newSingleThreadScheduledExecutor()
                     .schedule(this::doConnect, 3, TimeUnit.SECONDS);
        }
    }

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