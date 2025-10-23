package com.ucd.chat.message.controller;

import com.ucd.chat.message.service.PresenceClient;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

@RestController
public class MessageController {
    private final MessageService messageService;
    public MessageController(MessageService messageService) { this.messageService = messageService; }

    private final PresenceClient presence;

    // simple in-memory outbox for recipients who are offline
    private final List<Map<String, Object>> outbox =
            Collections.synchronizedList(new ArrayList<>());

    public MessageController(PresenceClient presence) {
        this.presence = presence;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        return Map.of("status", "ok");
    }

    /**
     * Create a message. If recipient is ONLINE -> action=SENT, otherwise STORED_FOR_LATER.
     * Validates required fields and handles presence service being unavailable.
     */
    @PostMapping("/messages")
    public ResponseEntity<Map<String, Object>> create(@RequestBody Map<String, Object> in) {
        // 1) Basic validation (Oct 21–24 goal)
        var missing = requiredMissing(in, "chatId", "senderId", "recipientId", "text");
        if (!missing.isEmpty()) {
            Map<String, Object> body = Map.of(
                    "error", "VALIDATION_ERROR",
                    "missing", missing
            );
            System.out.println("/messages validation failed: " + body);
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(body);
        }

        String recipientId = String.valueOf(in.get("recipientId"));

        // 2) Presence query 
        List<Map<String, Object>> online = presence.getOnlineUsers();
        if (online == null) online = List.of();

        // If presence service unreachable or empty list, treat as unavailable
        if (online.isEmpty()) {
            Map<String, Object> body = Map.of(
                    "error", "PRESENCE_UNAVAILABLE",
                    "message", in,
                    "ts", Instant.now().toString()
            );
            System.out.println("Presence unavailable; storing later by default: " + body);
            outbox.add(appendTs(in));
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(body);
        }

        boolean isOnline = online.stream()
                .anyMatch(u -> recipientId.equals(String.valueOf(u.get("userId"))));

        String action = isOnline ? "SENT" : "STORED_FOR_LATER";

        // 3) “store for later” logic 
        if (!isOnline) {
            outbox.add(appendTs(in));
        }

        Map<String, Object> resp = new LinkedHashMap<>();
        resp.put("action", action);
        resp.put("message", in);
        resp.put("ts", Instant.now().toString());

        System.out.println("/messages → recipient=" + recipientId + " | action=" + action + " | body=" + in);
        return ResponseEntity.ok(resp);
    }

    /** Return everything currently stored for later (very simple demo outbox). */
    @GetMapping("/outbox")
    public List<Map<String, Object>> getOutbox(@RequestParam(required = false) String recipientId) {
        List<Map<String, Object>> copy;
        synchronized (outbox) {
            copy = new ArrayList<>(outbox);
        }
        if (recipientId == null || recipientId.isBlank()) return copy;
        return copy.stream()
                .filter(m -> recipientId.equals(String.valueOf(m.get("recipientId"))))
                .collect(Collectors.toList());
    }

    /** Utility: find which required fields are missing. */
    private List<String> requiredMissing(Map<String, Object> in, String... required) {
        List<String> missing = new ArrayList<>();
        for (String k : required) {
            if (!in.containsKey(k) || String.valueOf(in.get(k)).isBlank()) {
                missing.add(k);
            }
        }
        return missing;
    }

    private Map<String, Object> appendTs(Map<String, Object> in) {
        Map<String, Object> withTs = new LinkedHashMap<>(in);
        withTs.put("ts", Instant.now().toString());
        return withTs;
    }
}
