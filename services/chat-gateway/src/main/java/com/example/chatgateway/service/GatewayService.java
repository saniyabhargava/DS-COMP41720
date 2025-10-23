package com.example.chatgateway.service;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestTemplate;

@Service
public class GatewayService {

    @Value("${user.service.baseUrl}")
    private String userServiceUrl;

    @Value("${message.service.baseUrl}")
    private String messageServiceUrl;

    private final RestTemplate restTemplate = new RestTemplate();

    // Forward POST requests to User Service
    public ResponseEntity<String> forwardUserPost(String path, Object payload) {
        try {
            return restTemplate.postForEntity(userServiceUrl + path, payload, String.class);
        } catch (HttpClientErrorException | HttpServerErrorException ex) {
            return ResponseEntity.status(ex.getStatusCode()).body(ex.getResponseBodyAsString());
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body("Failed to reach user service");
        }
    }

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
            return ResponseEntity.internalServerError().body("Failed to reach user service");
        }
    }

    public ResponseEntity<?> sendMessage(Map<String, Object> body) {
        String recipientId = String.valueOf(body.get("recipientId"));
        // Presence check
        String presenceUrl = userServiceUrl + "/online/" + recipientId;
        Boolean isOnline = restTemplate.getForObject(presenceUrl, Boolean.class);

        // Annotate status for message-service to persist
        body.put("status", (isOnline != null && isOnline) ? "SENT" : "STORED_FOR_LATER");

        // Forward to message-service
        String url = messageServiceUrl + "/send";
        return restTemplate.exchange(url, HttpMethod.POST, new HttpEntity<>(body), String.class);
    }
}


