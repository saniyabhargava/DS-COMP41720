package com.example.chatgateway.controller;

import java.util.Map;

import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Controller;

import com.example.chatgateway.service.GatewayService;

@Controller
public class GatewayWebSocketController {

    private final GatewayService gatewayService;
    private final SimpMessagingTemplate messagingTemplate;

    public GatewayWebSocketController(GatewayService gatewayService,
                                      SimpMessagingTemplate messagingTemplate) {
        this.gatewayService = gatewayService;
        this.messagingTemplate = messagingTemplate;
    }

    @MessageMapping("/sendMessage")
    public void sendMessage(@Payload Map<String, Object> message) {
        System.out.println("Received WS message: " + message);

        String senderId = String.valueOf(message.get("senderId"));
        String recipientId = String.valueOf(message.get("recipientId"));

        // Send log to frontend
        messagingTemplate.convertAndSend("/queue/ack-" + senderId,
                Map.of("log", "Received WS message: " + message));

        // Check sender exists and is online
        if (!gatewayService.doesUserExist(senderId) || !gatewayService.isUserOnline(senderId)) {
            System.out.println("Sender not online or does not exist: " + senderId);
            messagingTemplate.convertAndSend("/queue/errors-" + senderId,
                    Map.of("error", "Sender not logged in or does not exist"));
            return;
        }

        // Check recipient status via ws
        boolean recipientOnline = gatewayService.isUserOnline(recipientId);
        message.put("status", recipientOnline ? "SENT" : "STORED_FOR_LATER");
        System.out.println("Recipient online: " + recipientOnline);

        // Send recipient status log
        messagingTemplate.convertAndSend("/queue/ack-" + senderId,
                Map.of("log", "Recipient online: " + recipientOnline));

        // Always forward via REST to Message Service for persistence
        // even the WS send the real time message, it is good to send the message to database for history
        var response = gatewayService.sendMessage(message, recipientOnline);
        System.out.println("Message stored/forwarded via REST: " + response.getBody());

        // Send message storage log to frontend
        messagingTemplate.convertAndSend("/queue/ack-" + senderId,
                Map.of("log", "Message stored/forwarded via REST: " + response.getBody()));


        // Push message via WebSocket if recipient is online
        if (recipientOnline) {
            messagingTemplate.convertAndSend("/queue/messages-" + recipientId, response.getBody());
        }

        // Always send ACK to sender
        messagingTemplate.convertAndSend("/queue/ack-" + senderId, response.getBody());
    }

}
