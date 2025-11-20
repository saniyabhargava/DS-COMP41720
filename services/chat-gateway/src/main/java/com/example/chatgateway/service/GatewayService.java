package com.example.chatgateway.service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestTemplate;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;

@Service
public class GatewayService {

    @Value("${user.service.baseUrl}")
    private String userServiceUrl;

    @Value("${message.service.baseUrl}")
    private String messageServiceUrl;

    private final RestTemplate restTemplate = new RestTemplate();

    // In-memory cache for fallback
    private final Map<String, Boolean> userOnlineCache = new ConcurrentHashMap<>();

    // ------------------------
    // USER SERVICE CALLS
    // ------------------------

    @CircuitBreaker(name = "userService", fallbackMethod = "userFallback")
    @Retry(name = "userService")
    public boolean isUserOnline(String userId) {
        String url = userServiceUrl + "/online/" + userId;
        Boolean online = restTemplate.getForObject(url, Boolean.class);
        userOnlineCache.put(userId, online); // Update cache
        return online != null && online;
    }

    // Fallback for CircuitBreaker
    public boolean userFallback(String userId, Throwable ex) {
        System.out.println("[GatewayService] UserService DOWN — fallback for " + userId);
        return userOnlineCache.getOrDefault(userId, false);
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

    // ------------------------
    // MESSAGE SERVICE CALLS
    // ------------------------

    public ResponseEntity<?> sendMessage(Map<String, Object> body) {
        String recipientId = String.valueOf(body.get("recipientId"));

        // Check recipient's online status using resilient method
        boolean recipientOnline = isUserOnline(recipientId);

        return sendMessage(body, recipientOnline);
    }

    public ResponseEntity<?> sendMessage(Map<String, Object> body, boolean recipientOnline) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("sender", body.get("sender"));
        payload.put("receiver", body.get("receiver"));
        payload.put("content", body.get("content"));
        payload.put("status", recipientOnline ? "SENT" : "STORED_FOR_LATER");

        String url = messageServiceUrl + "/messages?delivered=" + recipientOnline;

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

    // ------------------------
    // PENDING MESSAGES
    // ------------------------

    public List<Map<String, Object>> fetchPendingMessages(String userId) {
        try {
            String url = messageServiceUrl + "/pending?user=" + userId;
            ResponseEntity<List> response = restTemplate.getForEntity(url, List.class);
            return response.getBody() != null ? response.getBody() : List.of();
        } catch (Exception e) {
            e.printStackTrace();
            return List.of();
        }
    }
}
