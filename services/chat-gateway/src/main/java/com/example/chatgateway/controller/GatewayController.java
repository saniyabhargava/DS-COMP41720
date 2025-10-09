package com.example.chatgateway.controller;

import com.example.chatgateway.service.GatewayService;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.ResponseEntity;
import java.util.Map;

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

    @PostMapping("/messages")
    public ResponseEntity<String> sendMessage(@RequestBody Map<String, Object> payload) {
        return gatewayService.forwardMessage(payload);
    }
}
