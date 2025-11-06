package com.ucd.chat.message.controller;

import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
 import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.service.MessageService;
import com.ucd.chat.message.ws.MessageWebSocketHandler;

@RestController
@RequestMapping("/api/message")
public class MessageController {
    private static final Logger log = LoggerFactory.getLogger(MessageController.class);
    private final MessageService svc;
    private final MessageWebSocketHandler ws;

    public MessageController(MessageService svc, MessageWebSocketHandler ws) {
        this.svc = svc; this.ws = ws;
    }

    // Gateway always calls this to log/queue. We also push a WS "DELIVER" back to gateway immediately.
    @PostMapping("/messages")
    public ResponseEntity<?> postMessage(@RequestBody Map<String, Object> body) {
        Message m = MessageService.fromFlexibleBody(body);
        if (m.getSender() == null || m.getReceiver() == null || m.getContent() == null) {
            return ResponseEntity.badRequest().body(Map.of("error","sender/receiver/content required"));
        }
        svc.accept(m);          // queue
        ws.pushDeliver(m);      // real-time path
        return ResponseEntity.accepted().build();
    }
    // Gateway drains queued messages on login.
    @GetMapping("/pending")
    public List<Message> pending(@RequestParam("user") String user) {
        return svc.drainFor(user);
    }
}
