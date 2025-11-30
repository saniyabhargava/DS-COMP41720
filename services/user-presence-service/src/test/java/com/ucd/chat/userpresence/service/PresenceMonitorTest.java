package com.ucd.chat.userpresence.service;

import com.ucd.chat.userpresence.model.User;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.LocalDateTime;
import java.util.List;

class PresenceMonitorTest {

    @Test
    void testInactiveUserMarkedOffline() {
        // Create a mock UserService to avoid real database calls
        UserService mockService = Mockito.mock(UserService.class);

        // Create a user and simulate inactivity
        User u = new User();
        u.setUserId(1L);
        u.setUsername("alice");
        u.setOnline(true);
        u.setLastActiveAt(LocalDateTime.now().minusMinutes(10)); // Simulate 10min inactivity

        // Define mock behaviour
        Mockito.when(mockService.getAllUsers()).thenReturn(List.of(u)); // Return test user
        Mockito.when(mockService.setUserOffline(1L)).thenReturn(true); // Simulate successful offline update

        // Create presence monitor and run check
        PresenceMonitor monitor = new PresenceMonitor(mockService);
        monitor.checkInactiveUsers();

        // Verify inactive user was marked offline
        Mockito.verify(mockService).setUserOffline(1L);
    }
}
