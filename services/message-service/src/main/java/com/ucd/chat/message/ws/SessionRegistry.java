package com.ucd.chat.message.ws;

import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketSession;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class SessionRegistry {

    // Stores all active WebSocket sessions from chat-gateway
    private final Set<WebSocketSession> gatewaySessions = ConcurrentHashMap.newKeySet();

    public void add(WebSocketSession s) { gatewaySessions.add(s); } // Add a new session when gateway connects
    public void remove(WebSocketSession s) { gatewaySessions.remove(s); } // Remove session when gateway disconnects
    public Set<WebSocketSession> sessions() { return gatewaySessions; } // Used to broadcast messages
    public boolean hasGateway() { return !gatewaySessions.isEmpty(); } // Quick check if any gateway is connected
}
