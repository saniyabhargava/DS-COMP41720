package com.example.chatgateway.controller;

import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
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

    // Send a message
    @PostMapping("/messages")
    public ResponseEntity<String> sendMessage(@RequestBody Map<String, Object> payload) {
        return gatewayService.handleMessage(payload);
    }
}
