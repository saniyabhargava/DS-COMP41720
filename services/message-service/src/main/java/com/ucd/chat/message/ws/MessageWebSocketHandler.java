package com.ucd.chat.message.ws;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ucd.chat.message.model.Message;
import org.slf4j.Logger; import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.util.Map;

@Component
public class MessageWebSocketHandler extends TextWebSocketHandler {
    private static final Logger log = LoggerFactory.getLogger(MessageWebSocketHandler.class);
    private final SessionRegistry registry;
    private final ObjectMapper mapper = new ObjectMapper();

    public MessageWebSocketHandler(SessionRegistry registry) { this.registry = registry; }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        registry.add(session);
        log.info("Gateway WS connected: {}", session.getId());
    }

    @Override
    public void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
        var node = mapper.readTree(message.getPayload());
        var type = node.path("type").asText("");
        if ("PING".equals(type)) {
            session.sendMessage(new TextMessage("{\"type\":\"PONG\"}"));
        } else {
            log.warn("Unknown WS type: {}", type);
        }
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        registry.remove(session);
        log.info("Gateway WS disconnected: {}", session.getId());
    }

    /** push a delivery event back to the gateway */
    public void pushDeliver(Message m) {
        if (!registry.hasGateway()) return;
        try {
            String payload = mapper.writeValueAsString(Map.of("type","DELIVER","message", m));
            for (var s : registry.sessions()) if (s.isOpen()) s.sendMessage(new TextMessage(payload));
            log.info("Pushed DELIVER to GW for receiver={}", m.getReceiver());
        } catch (Exception e) {
            log.error("WS push failed", e);
        }
    }
}
