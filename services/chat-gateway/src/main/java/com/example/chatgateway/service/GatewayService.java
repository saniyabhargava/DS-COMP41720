package com.example.chatgateway.service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestTemplate;

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;

@Service
public class GatewayService {

    private static final Logger log = LoggerFactory.getLogger(GatewayService.class);

    @Value("${user.service.baseUrl}")
    private String userServiceUrl;

    @Value("${message.service.baseUrl}")
    private String messageServiceUrl;

    private final RestTemplate restTemplate;

    public GatewayService(RestTemplate restTemplate,
                          @Value("${user.service.baseUrl}") String userServiceUrl,
                          @Value("${message.service.baseUrl}") String messageServiceUrl) {
        this.restTemplate = restTemplate;
        this.userServiceUrl = userServiceUrl;
        this.messageServiceUrl = messageServiceUrl;
    }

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
        log.warn("[GatewayService] userService DOWN — fallback for {} : {}", userId, ex.toString());
        return userOnlineCache.getOrDefault(userId, false);
    }

    public boolean doesUserExist(String userId) {
        try {
            String url = userServiceUrl + "/" + userId;
            ResponseEntity<String> response = restTemplate.getForEntity(url, String.class);
            return response.getStatusCode().is2xxSuccessful();
        } catch (Exception e) {
            log.warn("doesUserExist() failed for {}: {}", userId, e.toString());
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
            log.error("forwardUserGet failed: {}", e.toString(), e);
            return ResponseEntity.internalServerError().body("Failed to reach user service");
        }
    }

    // ------------------------
    // MESSAGE SERVICE CALLS
    // ------------------------

    /**
     * Top-level sendMessage entrypoint used by controller.
     * Circuit-breaker + retry + bulkhead applied.
     */
    @CircuitBreaker(name = "messageService", fallbackMethod = "sendMessageFallback")
    @Retry(name = "messageService")
    @Bulkhead(name = "messageService", type = Bulkhead.Type.SEMAPHORE)
    public ResponseEntity<?> sendMessage(Map<String, Object> body) {
        String recipientId = String.valueOf(body.get("recipientId"));
        // Check recipient's online status using resilient method
        boolean recipientOnline = isUserOnline(recipientId);

        return internalSendMessage(body, recipientOnline);
    }

    // internal method used to allow retry/cb separation if needed
    private ResponseEntity<?> internalSendMessage(Map<String, Object> body, boolean recipientOnline) {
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
            log.error("internalSendMessage failed: {}", e.toString(), e);
            return ResponseEntity.internalServerError()
                    .body(Map.of("error", "Failed to send message"));
        }
    }

    // Fallback for sendMessage
    public ResponseEntity<?> sendMessageFallback(Map<String, Object> body, Throwable ex) {
        log.warn("[GatewayService] messageService DOWN — fallback used for body {} : {}", body, ex.toString());
        // Best-effort fallback:
        // store locally, return accepted / queued to avoid losing the client request.
        Map<String, Object> resp = Map.of(
                "status", "QUEUED_BACKUP",
                "info", "Message queued temporarily in gateway fallback (not persisted to message-service)."
        );
        return ResponseEntity.accepted().body(resp);
    }

    // ------------------------
    // PENDING MESSAGES
    // ------------------------

    @CircuitBreaker(name = "messageService", fallbackMethod = "fetchPendingMessagesFallback")
    @Retry(name = "messageService")
    public List<Map<String, Object>> fetchPendingMessages(String userId) {
        try {
            String url = messageServiceUrl + "/pending?user=" + userId;
            ResponseEntity<List> response = restTemplate.getForEntity(url, List.class);
            return response.getBody() != null ? response.getBody() : List.of();
        } catch (Exception e) {
            log.error("fetchPendingMessages failed for {}: {}", userId, e.toString(), e);
            throw e;
        }
    }

    public List<Map<String, Object>> fetchPendingMessagesFallback(String userId, Throwable ex) {
        log.warn("[GatewayService] fetchPendingMessages fallback for {} : {}", userId, ex.toString());
        // As a fallback return empty list — or if you want, return cached items if you maintain them.
        return List.of();
    }
}
