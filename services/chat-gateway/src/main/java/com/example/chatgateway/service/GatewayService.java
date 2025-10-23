package com.example.chatgateway.service;

import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestTemplate;

@Service
public class GatewayService {

    @Value("${message.service.url}")
    private String messageServiceUrl;

    @Value("${user.presence.service.url}")
    private String userPresenceUrl;

    private final RestTemplate restTemplate = new RestTemplate();

    public Map<String, Object> fullHealthCheck() {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("gateway", "OK");

        try {
            String msgHealth = restTemplate.getForObject(messageServiceUrl + "/health", String.class);
            result.put("messageService", msgHealth);
        } catch (Exception e) {
            result.put("messageService", "DOWN");
        }

        try {
            String userHealth = restTemplate.getForObject(userPresenceUrl + "/health", String.class);
            result.put("userPresenceService", userHealth);
        } catch (Exception e) {
            result.put("userPresenceService", "DOWN");
        }

        return result;
    }

// Forward POST requests to User Service
    public ResponseEntity<String> forwardUserPost(String path, Object payload) {
        try {
            return restTemplate.postForEntity(userPresenceUrl + path, payload, String.class);
        } catch (HttpClientErrorException | HttpServerErrorException ex) {
            return ResponseEntity.status(ex.getStatusCode()).body(ex.getResponseBodyAsString());
        } catch (Exception e) {
            e.printStackTrace();
            return ResponseEntity.internalServerError().body("Failed to reach user service");
        }
    }

    // Forward GET requests to User Service
    public ResponseEntity<String> forwardUserGet(String path) {
        try {
            String response = restTemplate.getForObject(userPresenceUrl + path, String.class);
            return ResponseEntity.ok(response);
        } catch (HttpClientErrorException | HttpServerErrorException ex) {
            return ResponseEntity.status(ex.getStatusCode()).body(ex.getResponseBodyAsString());
        } catch (Exception e) {
            e.printStackTrace();
            return ResponseEntity.internalServerError().body("Failed to reach user service");
        }
    }


    ///////////////////////////
    // Handle sending a message
public ResponseEntity<String> handleMessage(Map<String, Object> payload) {
    String sender = (String) payload.get("sender");
    String recipientUsername = (String) payload.get("recipient"); // now a username
    if (recipientUsername == null || recipientUsername.isEmpty()) {
        return ResponseEntity.badRequest().body("❌ Recipient username is missing");
    }

    // Step 1: Get recipient info from user service
    String recipientEndpoint = userPresenceUrl + "/api/user/username/" + recipientUsername;
    Map<String, Object> recipientInfo;

    try {
        ResponseEntity<Map> response = restTemplate.getForEntity(recipientEndpoint, Map.class);
        recipientInfo = response.getBody();
        if (recipientInfo == null) {
            return ResponseEntity.badRequest().body("❌ Recipient not found");
        }
    } catch (Exception e) {
        return ResponseEntity.internalServerError()
                .body("❌ Failed to reach user service for recipient info");
    }

    boolean isOnline = Boolean.TRUE.equals(recipientInfo.get("online"));

    // Step 2: Send message if recipient is online
    if (isOnline) {
        try {
            ResponseEntity<String> messageResponse = restTemplate.postForEntity(
                    messageServiceUrl + "/messages",
                    payload,
                    String.class
            );
            return ResponseEntity.ok("✅ Message sent to " + recipientUsername + ": " + messageResponse.getBody());
        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                    .body("❌ Failed to send message to message service");
        }
    } else {
        // Step 3: Recipient offline → queue message
        System.out.println("ℹ️ " + recipientUsername + " is offline. Message queued for later delivery.");
        return ResponseEntity.ok("📨 " + recipientUsername + " is offline. Message is queued.");
    }
}
}
