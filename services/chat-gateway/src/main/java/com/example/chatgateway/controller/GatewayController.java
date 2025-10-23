package com.example.chatgateway.controller;

import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.example.chatgateway.service.GatewayService;

@RestController
@RequestMapping("/gateway")
public class GatewayController {

    private final GatewayService gatewayService;

    public GatewayController(GatewayService gatewayService) {
        this.gatewayService = gatewayService;
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        return gatewayService.fullHealthCheck();
    }

    @PostMapping("/register")
    public ResponseEntity<String> register(@RequestBody Object payload) {
        return gatewayService.forwardUserPost("/register", payload);
    }

    @PostMapping("/login")
    public ResponseEntity<String> login(@RequestBody Object payload) {
        return gatewayService.forwardUserPost("/login", payload);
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

    // Send a message
    @PostMapping("/messages")
    public ResponseEntity<String> sendMessage(@RequestBody Map<String, Object> payload) {
        return gatewayService.handleMessage(payload);
    }
}
