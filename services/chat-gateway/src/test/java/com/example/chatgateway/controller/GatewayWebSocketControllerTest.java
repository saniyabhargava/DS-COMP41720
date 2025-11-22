package com.example.chatgateway.controller;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import org.springframework.http.ResponseEntity;
import org.springframework.messaging.simp.SimpMessagingTemplate;

import com.example.chatgateway.service.GatewayService;

class GatewayWebSocketControllerTest {

    private GatewayService gatewayService;
    private SimpMessagingTemplate messagingTemplate;
    private GatewayWebSocketController controller;

    @BeforeEach
    void setUp() {
        gatewayService = mock(GatewayService.class);
        messagingTemplate = mock(SimpMessagingTemplate.class);
        controller = new GatewayWebSocketController(gatewayService, messagingTemplate);
    }

    @Test
    void testSendMessage_sendsAckIfSenderInvalid() {
        Map<String,Object> message = Map.of("sender","u1","receiver","u2","content","hello");
        when(gatewayService.doesUserExist("u1")).thenReturn(false);

        controller.sendMessage(message);

        verify(messagingTemplate).convertAndSend(eq("/queue/errors-u1"), anyMap());
    }

    @Test
    void testSendMessage_sendsMessageIfRecipientOnline() {
        Map<String,Object> message = new HashMap<>();
        message.put("sender","u1");
        message.put("receiver","u2");
        message.put("content","hello");
        when(gatewayService.doesUserExist("u1")).thenReturn(true);
        when(gatewayService.isUserOnline("u1")).thenReturn(true);
        when(gatewayService.isUserOnline("u2")).thenReturn(true);
        when(gatewayService.sendMessage(anyMap()))
        .thenAnswer(invocation -> ResponseEntity.ok(Map.of("status","ok")));


        controller.sendMessage(message);

        verify(messagingTemplate, atLeastOnce()).convertAndSend(eq("/queue/messages-u2"), anyMap());
    }
}
