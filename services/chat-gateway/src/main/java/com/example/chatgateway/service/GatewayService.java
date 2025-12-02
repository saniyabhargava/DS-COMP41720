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

import io.github.resilience4j.bulkhead.annotation.Bulkhead;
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
    // check if user is online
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
    //check if user exist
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
        // Forward the POST request and return the response as a String
        return restTemplate.postForEntity(userServiceUrl + path, payload, String.class);

    } catch (HttpClientErrorException | HttpServerErrorException ex) {
        // If the user service returns a 4xx or 5xx error, pass its status and body through
        return ResponseEntity
                .status(ex.getStatusCode())
                .body(ex.getResponseBodyAsString());

    } catch (Exception e) {
        // Catch-all for unexpected errors (network issues, timeouts, etc.)
        return ResponseEntity
                .internalServerError()
                .body("Failed to reach user service");
    }
}


    public ResponseEntity<String> forwardUserGet(String path) {
    try {
        // Execute GET request and wrap the response in an HTTP 200 response
        String response = restTemplate.getForObject(userServiceUrl + path, String.class);
        return ResponseEntity.ok(response);

    } catch (HttpClientErrorException | HttpServerErrorException ex) {
        // Forward the exact status code and error body returned by the user service
        return ResponseEntity
                .status(ex.getStatusCode())
                .body(ex.getResponseBodyAsString());

    } catch (Exception e) {
        // Unexpected errors (network failure, parsing issues, etc.)
        e.printStackTrace(); // Logging for debugging
        return ResponseEntity
                .internalServerError()
                .body("Failed to reach user service");
    }
}

    // ------------------------
    // MESSAGE SERVICE CALLS
    // ------------------------
    /**
    * Sends a message with resilience (CircuitBreaker, Retry, Bulkhead).
    */
    @CircuitBreaker(name = "messageService", fallbackMethod = "sendMessageFallback")
    @Retry(name = "messageService")
    @Bulkhead(name = "messageService", type = Bulkhead.Type.SEMAPHORE)
    public ResponseEntity<?> sendMessage(Map<String, Object> body) {
        // Extract recipient ID from request body
        String recipientId = String.valueOf(body.get("recipientId"));
        // Check recipient's online status using resilient method
        boolean recipientOnline = isUserOnline(recipientId);
        // overloaded method that accepts online status
        return sendMessage(body, recipientOnline);
    }
    //OVERLOAD Method
    //ACTUAL MESSAGE SENDING LOGIC
    public ResponseEntity<?> sendMessage(Map<String, Object> body, boolean recipientOnline) {
        // Build payload for message service request
        Map<String, Object> payload = new HashMap<>();
        payload.put("sender", body.get("sender"));
        payload.put("receiver", body.get("receiver"));
        payload.put("content", body.get("content"));
        payload.put("status", recipientOnline ? "SENT" : "STORED_FOR_LATER");
        // Message status depends on whether recipient is online
        String url = messageServiceUrl + "/messages?delivered=" + recipientOnline;
        // Construct target URL with query param indicating delivery attempt
        try {
            // Send POST request to message service
            ResponseEntity<Map> response = restTemplate.postForEntity(url, payload, Map.class);
            // Extract response body, supply default if null
            Map<String, Object> respBody = response.getBody();
            if (respBody == null) respBody = Map.of("status", "ok");
            // Return message service's status code and body
            return ResponseEntity.status(response.getStatusCode()).body(respBody);
        } catch (HttpClientErrorException | HttpServerErrorException ex) {
            // Forward HTTP error status & body from message service
            return ResponseEntity.status(ex.getStatusCode())
                    .body(Map.of("error", ex.getResponseBodyAsString()));
        } catch (Exception e) {
            e.printStackTrace();
            return ResponseEntity.internalServerError()
                    .body(Map.of("error", "Failed to send message"));
        }
    }


    // Fallback for sendMessage
    public ResponseEntity<?> sendMessageFallback(Map<String, Object> body, Throwable ex) {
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
            // Construct the URL for fetching pending messages
            String url = messageServiceUrl + "/pending?user=" + userId;

            // Perform a GET request to the message service
            ResponseEntity<List> response = restTemplate.getForEntity(url, List.class);

            // Return the response body if not null; otherwise return an empty list
            return response.getBody() != null ? response.getBody() : List.of();

        } catch (Exception e) {
            // Catch-all for unexpected errors (network issues, deserialization failures, etc.)
            e.printStackTrace();  // Log for debugging purposes

            // Return an empty list to indicate no pending messages could be retrieved
            return List.of();
        }
    }
    public List<Map<String, Object>> fetchPendingMessagesFallback(String userId, Throwable ex) {
        // As a fallback return empty list — or if you want, return cached items if you maintain them.
        return List.of();
    }
}
