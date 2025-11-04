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

    // User Service WebSocket URL
    private final String wsUrl = "ws://localhost:8081/ws"; // adjust if needed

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
            client.doHandshake(new WebSocketHandler() {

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
                        System.out.println("[PresenceSubscriber] User online: " + userId);

                        // fetch pending messages
                        List<Map<String, Object>> pending = gatewayService.fetchPendingMessages(userId);

                        if (!pending.isEmpty()) {
                            System.out.println("[PresenceSubscriber] Sending " + pending.size() + " pending messages to user " + userId);

                            // push each message via WebSocket
                            pending.forEach(msg ->
                                    messagingTemplate.convertAndSend("/queue/messages-" + userId, msg)
                            );
                        }
                    }
                }

                @Override
                public void handleTransportError(WebSocketSession session, Throwable exception) {
                    System.out.println("[PresenceSubscriber] Transport error: " + exception.getMessage());
                }

                @Override
                public void afterConnectionClosed(WebSocketSession session, CloseStatus closeStatus) {
                    System.out.println("[PresenceSubscriber] WS closed. Reconnecting in 3s...");
                    Executors.newSingleThreadScheduledExecutor()
                            .schedule(PresenceSubscriber.this::doConnect, 3, TimeUnit.SECONDS);
                }

                @Override
                public boolean supportsPartialMessages() {
                    return false;
                }
            }, wsUrl).get();
        } catch (Exception e) {
            System.out.println("[PresenceSubscriber] Connect failed, retrying in 3s: " + e.getMessage());
            Executors.newSingleThreadScheduledExecutor().schedule(this::doConnect, 3, TimeUnit.SECONDS);
        }
    }
}
