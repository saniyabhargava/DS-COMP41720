package com.ucd.chat.userpresence.websocket;

import java.io.IOException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import com.ucd.chat.userpresence.model.User; // Thread-safe, multiple clients can safely connect/disconnect at same time

// Core of real-time communication in user presence service
// Handles all active WebSocket sessions (open/close events)
// Broadcasts presence updates (JSON-formatted messages to all connected clients) whenever broadcastStatus(user) is called
@Component
public class UserPresenceWebSocketHandler extends TextWebSocketHandler {

    // WebSocketSession = each open connection (each browser, service, or client connected to /ws/presence).
    private final Set<WebSocketSession> activeSessions = ConcurrentHashMap.newKeySet(); // Keep track of all connected clients

    // When client connects, add new client' session to active list (so it can later receive updates)
    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        activeSessions.add(session);
        System.out.println("New WebSocket connection: " + session.getId());
    }

    // When client disconnects, remove their session from active list
    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) throws Exception {
        activeSessions.remove(session);
        System.out.println("WebSocket disconnected: " + session.getId());
    }

    // Broadcast user presence changes (to all connected clients)
    // Service layer calls this method when presence changes (login, logout, set-online, etc.)
    public void broadcastPresenceStatus(User user) {
        // JSON string
        String message = String.format(
            "{\"userId\":%d,\"username\":\"%s\",\"status\":\"%s\",\"lastActive\":\"%s\"}",
            user.getUserId(),
            user.getUsername(),
            user.isOnline() ? "online" : "offline",
            user.getLastActiveAt()
        );
        //PHIRADA ADDED THIS FOR TROUBLESHOOOTING IN HER TERMINAL
        System.out.println("[UserPresenceWebSocketHandler] Broadcasting to " + activeSessions.size() + " sessions: " + message);
        
        // Send message to every WebSocket client
        activeSessions.forEach(session -> {
            try {
                session.sendMessage(new TextMessage(message));
            } catch (IOException e) {
                e.printStackTrace();
            }
        });
    }
}
