package com.ucd.chat.message.config;

import com.ucd.chat.message.ws.MessageWebSocketHandler;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

@Configuration
@EnableWebSocket
public class WebSocketServerConfig implements WebSocketConfigurer {
    private final MessageWebSocketHandler handler;
    public WebSocketServerConfig(MessageWebSocketHandler handler) { this.handler = handler; }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        // Gateway connects here 
        registry.addHandler(handler, "/ws/messages").setAllowedOrigins("*");
    }
}




