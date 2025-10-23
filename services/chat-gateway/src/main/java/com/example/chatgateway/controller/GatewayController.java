package com.example.chatgateway.controller;

import com.example.chatgateway.service.GatewayService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/gateway")
public class GatewayController {
    private final GatewayService gatewayService;
    public GatewayController(GatewayService gatewayService) { this.gatewayService = gatewayService; }

    @PostMapping("/register")
    public ResponseEntity<?> register(@RequestBody Map<String, String> body) {
        return gatewayService.register(body);
    }

    @PostMapping("/login")
    public ResponseEntity<?> login(@RequestBody Map<String, String> body) {
        return gatewayService.login(body);
    }

    @PostMapping("/sendMessage")
    public ResponseEntity<?> sendMessage(@RequestBody Map<String, Object> body) {
        return gatewayService.sendMessage(body);
    }
}
