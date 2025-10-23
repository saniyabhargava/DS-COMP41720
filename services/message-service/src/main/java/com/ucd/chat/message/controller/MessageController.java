package com.ucd.chat.message.controller;

import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.service.MessageService;  // <-- important import
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.stream.Collectors;

@RestController
@RequestMapping(path = "/api/message", produces = MediaType.APPLICATION_JSON_VALUE)
public class MessageController {
    private final MessageService messageService;

    public MessageController(MessageService messageService) {
        this.messageService = messageService;
    }

    @PostMapping(path = "/send", consumes = MediaType.APPLICATION_JSON_VALUE)
    public Map<String, Object> send(@RequestBody Map<String, Object> body) {
        String senderId = String.valueOf(body.get("senderId"));
        String recipientId = String.valueOf(body.get("recipientId"));
        String text = String.valueOf(body.get("message"));
        String status = String.valueOf(body.getOrDefault("status", "STORED_FOR_LATER"));

        String chatId = (senderId.compareTo(recipientId) < 0)
                ? senderId + "-" + recipientId
                : recipientId + "-" + senderId;

        Message saved = messageService.save(chatId, senderId, recipientId, text, status);
        return Map.of(
                "messageId", saved.getMessageId(),
                "chatId", saved.getChatId(),
                "senderId", saved.getSenderId(),
                "recipientId", saved.getRecipientId(),
                "message", saved.getText(),
                "status", saved.getStatus()
        );
    }

    @GetMapping("/history/{chatId}")
    public ResponseEntity<?> historyByChatId(@PathVariable String chatId) {
        try {
            return ResponseEntity.ok(messageService.history(chatId));
        } catch (Exception e) {
            return ResponseEntity.status(500).body(Map.of("error", e.getMessage()));
        }
    }

    @GetMapping("/history/byUsers/{u1}/{u2}")
    public ResponseEntity<?> historyByUsers(@PathVariable String u1, @PathVariable String u2) {
        try {
            String chatId = (u1.compareTo(u2) < 0) ? u1 + "-" + u2 : u2 + "-" + u1;
            return ResponseEntity.ok(messageService.history(chatId));
        } catch (Exception e) {
            return ResponseEntity.status(500).body(Map.of("error", e.getMessage()));
        }
    }

    @GetMapping("/history")
    public ResponseEntity<?> all() {
        try {
            Map<String, List<Message>> all = messageService.all();
            List<Message> flat = all.values().stream().flatMap(List::stream).collect(Collectors.toList());
            return ResponseEntity.ok(Map.of("byChat", all, "flat", flat));
        } catch (Exception e) {
            return ResponseEntity.status(500).body(Map.of("error", e.getMessage()));
        }
    }
}
