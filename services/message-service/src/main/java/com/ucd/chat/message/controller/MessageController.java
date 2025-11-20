package com.ucd.chat.message.controller;

import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.persistence.MessageEntity;
import com.ucd.chat.message.service.MessageService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

/**
 * REST API for the message-service.
 * NOTE: we intentionally do NOT expose /health here to avoid a mapping clash
 * with HealthController (which already maps /api/message/health).
 */
@RestController
@RequestMapping("/api/message")
public class MessageController {

    private final MessageService service;

    public MessageController(MessageService service) {
        this.service = service;
    }

    /**
     * Create a message.
     * If delivered=false (default), it is queued in DB for later delivery.
     * If delivered=true, we still persist it but mark as already delivered.
     */
    @PostMapping("/messages")
    public ResponseEntity<MessageEntity> createMessage(
            @RequestBody Message body,
            @RequestParam(name = "delivered", required = false) Boolean deliveredParam
    ) {
        // If caller didn't specify ?delivered=..., assume it was delivered in real-time.
        boolean delivered = (deliveredParam != null) ? deliveredParam : true;
        MessageEntity saved = service.createMessage(body, delivered);
        return ResponseEntity.ok(saved);
    }

    /**
     * List all pending (undelivered) messages for a receiver.
     * Example: GET /api/message/pending?user=bob
     */
    @GetMapping("/pending")
    public ResponseEntity<List<MessageEntity>> getPending(@RequestParam("user") String user) {
        return ResponseEntity.ok(service.getPending(user));
    }

    /**
     * Mark all pending messages for a receiver as delivered=true.
     * This simulates "user came online and we drained the queue".
     * Returns the number of rows updated.
     */
    @PostMapping("/deliverPending")
    public ResponseEntity<Map<String, Integer>> deliverPending(@RequestParam("user") String user) {
        int updated = service.deliverPending(user);
        return ResponseEntity.ok(Map.of("deliveredCount", updated));
    }

    /**
     * Mark a single message as read=true and set readAt now.
     * Example: POST /api/message/messages/123/read
     */
    @PostMapping("/messages/{id}/read")
    public ResponseEntity<MessageEntity> markRead(@PathVariable("id") Long id) {
        return ResponseEntity.ok(service.markRead(id));
    }

    /**
     * Fetch one message by id, using it for testing.
     */
    @GetMapping("/messages/{id}")
    public ResponseEntity<MessageEntity> getOne(@PathVariable("id") Long id) {
        return ResponseEntity.ok(service.getById(id));
    }
}
