package com.example.chatgateway.controller;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.example.chatgateway.service.GatewayService;

@RestController
@RequestMapping("/api/gateway")
public class GatewayController {
    private final GatewayService gatewayService;
    public GatewayController(GatewayService gatewayService) { this.gatewayService = gatewayService; }


    @PostMapping("/register")
    public ResponseEntity<String> register(@RequestBody Object payload) {
        return gatewayService.forwardUserPost("/register", payload);
    }

    @PostMapping("/login")
    public ResponseEntity<?> login(@RequestBody Map<String, Object> payload) {
        // 1) Forward login to User Service
        ResponseEntity<String> loginResp = gatewayService.forwardUserPost("/login", payload);

        if (!loginResp.getStatusCode().is2xxSuccessful()) {
            return loginResp; // login failed, return immediately
        }

        // 2) Extract userId (from payload or login response)
        String userId = String.valueOf(payload.get("userId"));

        // 3) Fetch pending messages from Message Service
        List<Map<String, Object>> pendingMessages = gatewayService.fetchPendingMessages(userId);

        // 4) Build response using Optional to include only non-empty list
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("login", loginResp.getBody());

        Optional.of(pendingMessages)
                .filter(list -> !list.isEmpty())
                .ifPresent(list -> result.put("pendingMessages", list));

        return ResponseEntity.ok(result);
    }   

    @PostMapping("/logout/{id}")
    public ResponseEntity<String> logout(@PathVariable("id") Long id) {
        return gatewayService.forwardUserPost("/logout/" + id, null);
    }

    @PostMapping("/set-online/{id}")
    public ResponseEntity<String> setOnline(@PathVariable("id") Long id, @RequestBody Object payload) {
        return gatewayService.forwardUserPost("/set-online/" + id, payload);
    }

    @PostMapping("/offline/{id}")
    public ResponseEntity<String> setOffline(@PathVariable("id") Long id) {
        return gatewayService.forwardUserPost("/offline/" + id, null);
    }

    @PostMapping("/active/{id}")
    public ResponseEntity<String> updateActive(@PathVariable("id") Long id) {
        return gatewayService.forwardUserPost("/active/" + id, null);
    }

    // User Service endpoints (GET)
    @GetMapping("/{id}")
    public ResponseEntity<String> getUserById(@PathVariable("id") Long id) {
        return gatewayService.forwardUserGet("/" + id);
    }

    @GetMapping("/username/{username}")
    public ResponseEntity<String> getUserByUsername(@PathVariable("username") String username) {
        return gatewayService.forwardUserGet("/username/" + username);
    }

    @GetMapping("/online/{id}")
    public ResponseEntity<String> isOnline(@PathVariable("id") Long id) {
        return gatewayService.forwardUserGet("/online/" + id);
    }

    @GetMapping("/node/{id}")
    public ResponseEntity<String> getNode(@PathVariable("id") Long id) {
        return gatewayService.forwardUserGet("/node/" + id);
    }

    @PostMapping("/sendMessage")
    public ResponseEntity<?> sendMessage(@RequestBody Map<String, Object> body) {
        return gatewayService.sendMessage(body);
    }
}
