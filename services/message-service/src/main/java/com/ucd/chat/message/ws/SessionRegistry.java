package com.ucd.chat.message.ws;

import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketSession;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class SessionRegistry {
    private final Set<WebSocketSession> gatewaySessions = ConcurrentHashMap.newKeySet();

    public void add(WebSocketSession s) { gatewaySessions.add(s); }
    public void remove(WebSocketSession s) { gatewaySessions.remove(s); }
    public Set<WebSocketSession> sessions() { return gatewaySessions; }
    public boolean hasGateway() { return !gatewaySessions.isEmpty(); }
}
