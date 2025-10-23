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


