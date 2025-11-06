package com.example.chatgateway.service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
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

    // ====== User Service Forwarding ======

    public ResponseEntity<String> forwardUserPost(String path, Object payload) {
        try {
            return restTemplate.postForEntity(userServiceUrl + path, payload, String.class);
        } catch (HttpClientErrorException | HttpServerErrorException ex) {
            return ResponseEntity.status(ex.getStatusCode()).body(ex.getResponseBodyAsString());
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body("Failed to reach user service");
        }
    }

    public ResponseEntity<String> forwardUserGet(String path) {
        try {
            String response = restTemplate.getForObject(userServiceUrl + path, String.class);
            return ResponseEntity.ok(response);
        } catch (HttpClientErrorException | HttpServerErrorException ex) {
            return ResponseEntity.status(ex.getStatusCode()).body(ex.getResponseBodyAsString());
        } catch (Exception e) {
            e.printStackTrace();
            return ResponseEntity.internalServerError().body("Failed to reach user service");
        }
    }

    // ====== Message Sending (Overloaded Methods) ======

    /**
     * Used by REST controller — checks recipient's online status internally.
     */
    public ResponseEntity<?> sendMessage(Map<String, Object> body) {
        String recipientId = String.valueOf(body.get("recipientId"));

        // Check recipient's online status
        String presenceUrl = userServiceUrl + "/online/" + recipientId;
        Boolean isOnline = restTemplate.getForObject(presenceUrl, Boolean.class);
        boolean recipientOnline = isOnline != null && isOnline;

        // Delegate to the overloaded method
        return sendMessage(body, recipientOnline);
    }

    /**
     * Used by WebSocket controller — recipientOnline is already known.
     */
    public ResponseEntity<?> sendMessage(Map<String, Object> body, boolean recipientOnline) {
        // Build payload to send to message service
        Map<String, Object> payload = new HashMap<>();
        payload.put("senderId", body.get("senderId"));
        payload.put("receiverId", body.get("recipientId"));
        payload.put("message", body.get("message"));
        payload.put("status", recipientOnline ? "SENT" : "STORED_FOR_LATER"); // <-- set status correctly

        String url = messageServiceUrl + "/messages"; // Make sure baseUrl ends with /api/message

        try {
            ResponseEntity<Map> response = restTemplate.postForEntity(url, payload, Map.class);
            Map<String, Object> respBody = response.getBody();
            if (respBody == null) respBody = Map.of("status", "ok");
            return ResponseEntity.status(response.getStatusCode()).body(respBody);
        } catch (HttpClientErrorException | HttpServerErrorException ex) {
            return ResponseEntity.status(ex.getStatusCode())
                                .body(Map.of("error", ex.getResponseBodyAsString()));
        } catch (Exception e) {
            e.printStackTrace();
            return ResponseEntity.internalServerError()
                                .body(Map.of("error", "Failed to send message"));
        }
    }



    // ====== User Checks ======

    public boolean isUserOnline(String userId) {
        try {
            String url = userServiceUrl + "/online/" + userId;
            Boolean online = restTemplate.getForObject(url, Boolean.class);
            return online != null && online;
        } catch (Exception e) {
            return false;
        }
    }

    public boolean doesUserExist(String userId) {
        try {
            String url = userServiceUrl + "/" + userId;
            ResponseEntity<String> response = restTemplate.getForEntity(url, String.class);
            return response.getStatusCode().is2xxSuccessful();
        } catch (Exception e) {
            return false;
        }
    }
    /// use pending endpoint
    public List<Map<String, Object>> fetchPendingMessages(String userId) {
        try {
            // Match the Message Service endpoint
            String url = messageServiceUrl + "/pending?user=" + userId;
            ResponseEntity<List> response = restTemplate.getForEntity(url, List.class);
            return response.getBody() != null ? response.getBody() : List.of();
        } catch (Exception e) {
            e.printStackTrace();
            return List.of();
        }
    }
}
