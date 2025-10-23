package com.example.chatgateway.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.*;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.Map;

@Service
public class GatewayService {
    private final RestTemplate rest = new RestTemplate();

    @Value("${user.service.baseUrl}")
    private String userServiceUrl;

    @Value("${message.service.baseUrl}")
    private String messageServiceUrl;

    public ResponseEntity<?> register(Map<String, String> body) {
        String url = userServiceUrl + "/api/user/register";
        return rest.exchange(url, HttpMethod.POST, new HttpEntity<>(body), String.class);
    }

    public ResponseEntity<?> login(Map<String, String> body) {
        String url = userServiceUrl + "/api/user/login";
        return rest.exchange(url, HttpMethod.POST, new HttpEntity<>(body), String.class);
    }

    public ResponseEntity<?> sendMessage(Map<String, Object> body) {
        String recipientId = String.valueOf(body.get("recipientId"));
        // Presence check
        String presenceUrl = userServiceUrl + "/api/user/online/" + recipientId;
        Boolean isOnline = rest.getForObject(presenceUrl, Boolean.class);

        // Annotate status for message-service to persist
        body.put("status", (isOnline != null && isOnline) ? "SENT" : "STORED_FOR_LATER");

        // Forward to message-service
        String url = messageServiceUrl + "/api/message/send";
        return rest.exchange(url, HttpMethod.POST, new HttpEntity<>(body), String.class);
    }
}


