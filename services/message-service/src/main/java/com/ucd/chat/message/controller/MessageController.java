package com.ucd.chat.message.controller;

import com.ucd.chat.message.service.PresenceClient;
import org.springframework.web.bind.annotation.*;
import java.time.Instant;
import java.util.*;

@RestController
public class MessageController {
    private final PresenceClient presence;

    public MessageController(PresenceClient presence) { this.presence = presence; }

    @GetMapping("/health")
    public Map<String,String> health() {
        return Map.of("status","ok");
    }

    @PostMapping("/messages")
    public Map<String,Object> create(@RequestBody Map<String,Object> in) {
        String recipientId = String.valueOf(in.get("recipientId"));
        List<Map<String,Object>> online = presence.getOnlineUsers();
        boolean isOnline = online.stream().anyMatch(u -> recipientId.equals(String.valueOf(u.get("userId"))));
        String action = isOnline ? "SENT" : "STORED_FOR_LATER";
        System.out.println("📩 Msg to " + recipientId + " → " + action);
        return Map.of("action",action,"message",in,"ts", Instant.now().toString());
    }
}
