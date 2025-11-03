package com.ucd.chat.message.config;

import com.ucd.chat.message.ws.MessageWebSocketHandler;
import jakarta.annotation.PostConstruct;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.server.support.DefaultHandshakeHandler;
import org.springframework.web.socket.server.support.WebSocketHttpRequestHandler;
import org.springframework.web.servlet.handler.SimpleUrlHandlerMapping;

import java.util.HashMap;
import java.util.Map;

/**
 * Explicit WS mapping using SimpleUrlHandlerMapping + WebSocketHttpRequestHandler.
 */
@Configuration
public class WebSocketServerConfig {

    @Bean
    public SimpleUrlHandlerMapping webSocketMapping(MessageWebSocketHandler handler) {
        // Wrap our WebSocketHandler in an HTTP upgrade handler
        WebSocketHttpRequestHandler httpHandler =
                new WebSocketHttpRequestHandler(handler, new DefaultHandshakeHandler());

        Map<String, Object> urlMap = new HashMap<>();
        // The exact endpoint clients connect to:
        urlMap.put("/ws/messages", httpHandler);
        urlMap.put("/ws/messages/**", httpHandler);

        SimpleUrlHandlerMapping mapping = new SimpleUrlHandlerMapping();
        // Lower order means higher priority than DispatcherServlet, ensures upgrade happens
        mapping.setOrder(-1);
        mapping.setUrlMap(urlMap);
        return mapping;
    }

    @PostConstruct
    public void onStart() {
        System.out.println("[WS-Config] Explicit mapping active for /ws/messages");
    }
}
