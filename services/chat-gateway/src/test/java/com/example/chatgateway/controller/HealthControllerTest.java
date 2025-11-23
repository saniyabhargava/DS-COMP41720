package com.example.chatgateway.controller;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class HealthControllerTest {

    @Test
    void testHealth_returnsString() {
        HealthController controller = new HealthController();
        String result = controller.health();
        assertEquals("Chat Gateway service is healthy.", result);
    }
}
