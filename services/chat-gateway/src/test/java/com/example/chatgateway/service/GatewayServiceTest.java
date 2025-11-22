package com.example.chatgateway.service;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.RestTemplate;

class GatewayServiceTest {

    private RestTemplate restTemplate;
    private GatewayService gatewayService;

    @BeforeEach
    void setUp() {
        restTemplate = mock(RestTemplate.class);
        gatewayService = new GatewayService(restTemplate,
                "http://user-service",
                "http://message-service");
    }

    @Test
    void testDoesUserExist_returnsTrue() {
        when(restTemplate.getForEntity("http://user-service/user1", String.class))
                .thenReturn(ResponseEntity.ok("OK"));

        boolean exists = gatewayService.doesUserExist("user1");
        assertTrue(exists);
    }

    @Test
    void testIsUserOnline_returnsTrue() {
        when(restTemplate.getForObject("http://user-service/online/user1", Boolean.class))
                .thenReturn(true);

        boolean online = gatewayService.isUserOnline("user1");
        assertTrue(online);
    }

    @Test
    void testSendMessageFallback() {
        Map<String,Object> message = Map.of("sender","u1","receiver","u2","content","hi");
        ResponseEntity<?> response = gatewayService.sendMessageFallback(message, new RuntimeException("fail"));
        assertEquals(202, response.getStatusCodeValue());
        assertTrue(response.getBody().toString().contains("QUEUED_BACKUP"));
    }
}
