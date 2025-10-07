package com.example.chatgateway.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.http.ResponseEntity;
import java.util.*;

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

    public ResponseEntity<String> forwardMessage(Object payload) {
        try {
            return restTemplate.postForEntity(messageServiceUrl + "/messages", payload, String.class);
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body("Failed to reach message service");
        }
    }
}
