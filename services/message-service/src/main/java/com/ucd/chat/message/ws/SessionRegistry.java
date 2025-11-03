
package com.ucd.chat.message.ws;

import org.springframework.web.socket.WebSocketSession;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks active WebSocket sessions per recipient user.
 * Supports multiple tabs/windows for the same user.
 */
public class SessionRegistry {

    // recipientUserId refers to a set of sessions
    private final Map<String, Set<WebSocketSession>> sessions = new ConcurrentHashMap<>();

    public void add(String userId, WebSocketSession session) {
        sessions.computeIfAbsent(userId, k -> ConcurrentHashMap.newKeySet()).add(session);
    }

    public void remove(String userId, WebSocketSession session) {
        Set<WebSocketSession> set = sessions.get(userId);
        if (set != null) {
            set.remove(session);
            if (set.isEmpty()) sessions.remove(userId);
        }
    }

    public Set<WebSocketSession> get(String userId) {
        return sessions.getOrDefault(userId, Set.of());
    }
}
