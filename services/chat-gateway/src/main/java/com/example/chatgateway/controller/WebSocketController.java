package com.example.chatgateway.controller;

import com.example.chatgateway.service.GatewayService;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Controller;

import java.util.Map;

@Controller
public class WebSocketController {

    private final SimpMessagingTemplate messagingTemplate;
    private final GatewayService gatewayService;

    public WebSocketController(SimpMessagingTemplate messagingTemplate, GatewayService gatewayService) {
        this.messagingTemplate = messagingTemplate;
        this.gatewayService = gatewayService;
    }

    @MessageMapping("/sendMessage") // client sends to /app/sendMessage
    public void sendMessage(@Payload Map<String, Object> message) {
        // Forward message to message service
        Map<String, Object> savedMessage = (Map<String, Object>) gatewayService.sendMessage(message).getBody();

        if (savedMessage != null) {
            String recipientId = String.valueOf(savedMessage.get("recipientId"));
            // Push to recipient queue
            messagingTemplate.convertAndSend("/queue/messages-" + recipientId, savedMessage);
        }
    }
}
