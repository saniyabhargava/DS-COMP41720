package com.example.chatgateway.service;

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
    // Forward GET requests to User Service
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
    ////// for REST send to message service //////
    public ResponseEntity<?> sendMessage(Map<String, Object> body) {
        String recipientId = String.valueOf(body.get("recipientId"));
        // Presence check
        String presenceUrl = userServiceUrl + "/online/" + recipientId;
        Boolean isOnline = restTemplate.getForObject(presenceUrl, Boolean.class);

        // Annotate status for message-service to persist
        body.put("status", (isOnline != null && isOnline) ? "SENT" : "STORED_FOR_LATER");

        // Forward to message-service
        String url = messageServiceUrl + "/send";
        ResponseEntity<Map> response = restTemplate.postForEntity(url, body, Map.class);

        return ResponseEntity.status(response.getStatusCode()).body(response.getBody());
    }

///////// for websocket ///////////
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

    public Map<String, Object> forwardMessageToMessageService(Map<String, Object> message) {
        try {
            // Step 1: Check if recipient is online
            String recipientId = String.valueOf(message.get("recipientId"));
            String presenceUrl = userServiceUrl + "/online/" + recipientId;
            Boolean isOnline = restTemplate.getForObject(presenceUrl, Boolean.class);

            // Step 2: Annotate status
            message.put("status", (isOnline != null && isOnline) ? "SENT" : "STORED_FOR_LATER");

            // Step 3: Forward to message service
            String url = messageServiceUrl + "/send";
            ResponseEntity<Map> response = restTemplate.postForEntity(url, message, Map.class);

            return response.getBody() != null ? response.getBody() : Map.of();
        } catch (HttpClientErrorException | HttpServerErrorException ex) {
            return Map.of(
                "status", ex.getStatusCode().value(),
                "error", ex.getResponseBodyAsString()
            );
        } catch (Exception e) {
            e.printStackTrace();
            return Map.of("error", "Failed to reach message service");
        }
    }

}


