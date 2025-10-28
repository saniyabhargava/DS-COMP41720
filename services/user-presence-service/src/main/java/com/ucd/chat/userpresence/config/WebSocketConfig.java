package com.ucd.chat.userpresence.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer; // Interface to register WebSocket endpoints
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;
import com.ucd.chat.userpresence.websocket.UserPresenceWebSocketHandler; // Defines what happens when a WebSocket connects, disconnects, sends message

// Creates WebSocket endpoint /ws/presence
// When someone connects, uses UserPresenceWebSocketHandler class to handle all WebSocket activity
@Configuration
@EnableWebSocket
public class WebSocketConfig implements WebSocketConfigurer {

    // Handler reused every time someone connects to /ws/presence
    private final UserPresenceWebSocketHandler userPresenceWebSocketHandler;

    public WebSocketConfig(UserPresenceWebSocketHandler userPresenceWebSocketHandler) {
        this.userPresenceWebSocketHandler = userPresenceWebSocketHandler;
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(userPresenceWebSocketHandler, "/ws/presence")
                .setAllowedOrigins("*"); // allow cross-origin - any client can connect to this WebSocket endpoint
    }
}
