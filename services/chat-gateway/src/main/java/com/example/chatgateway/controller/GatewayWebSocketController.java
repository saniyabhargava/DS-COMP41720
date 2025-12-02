package com.example.chatgateway.controller;

import java.util.Map;

import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Controller;

import com.example.chatgateway.service.GatewayService;

@Controller
public class GatewayWebSocketController {
    // Service layer for REST forwarding
    private final GatewayService gatewayService;
    // Spring's template for sending messages to WebSocket clients
    private final SimpMessagingTemplate messagingTemplate;

    public GatewayWebSocketController(GatewayService gatewayService,
                                      SimpMessagingTemplate messagingTemplate) {
        this.gatewayService = gatewayService;
        this.messagingTemplate = messagingTemplate;
    }

    @MessageMapping("/sendMessage")
    public void sendMessage(@Payload Map<String, Object> message) {
        // Extract sender and recipient IDs from payload
        String senderId = String.valueOf(message.get("sender"));
        String recipientId = String.valueOf(message.get("receiver"));
        // Check if sender exists and is online
        if (!gatewayService.doesUserExist(senderId) || !gatewayService.isUserOnline(senderId)) {
             // Notify sender that they cannot send the message
            messagingTemplate.convertAndSend("/queue/errors-" + senderId,
                    Map.of("error", "Sender not logged in or does not exist"));
            return;
        }

        // ACK log
        messagingTemplate.convertAndSend("/queue/ack-" + senderId,
                Map.of("log", "Received WS message: " + message));
        // Check if recipient is online
        boolean recipientOnline = gatewayService.isUserOnline(recipientId);
        // Update message status depending on recipient's online status
        message.put("status", recipientOnline ? "SENT" : "STORED_FOR_LATER");

        // Forward via REST for persistence
        var response = gatewayService.sendMessage(message, recipientOnline);
        Object responseBody = response != null ? response.getBody() : "null";
        messagingTemplate.convertAndSend("/queue/ack-" + senderId,
                Map.of("log", "Message stored/forwarded via REST: " + responseBody));

        // Build WS payload
        Map<String,Object> wsPayload = Map.of(
            "sender", senderId,
            "content", message.get("content"),
            "status", message.get("status")
        );

        // Send to recipient if online
        if (recipientOnline) {
            messagingTemplate.convertAndSend("/queue/messages-" + recipientId, wsPayload);
        }

        // Send payload to sender (so they see the correct status)
        messagingTemplate.convertAndSend("/queue/ack-" + senderId, wsPayload);
    }
}
