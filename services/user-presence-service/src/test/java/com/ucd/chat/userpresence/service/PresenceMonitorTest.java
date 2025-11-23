package com.ucd.chat.userpresence.service;

import com.ucd.chat.userpresence.model.User;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.LocalDateTime;
import java.util.List;

class PresenceMonitorTest {

    @Test
    void testInactiveUserMarkedOffline() {
        UserService mockService = Mockito.mock(UserService.class);

        User u = new User();
        u.setUserId(1L);
        u.setUsername("alice");
        u.setOnline(true);
        u.setLastActiveAt(LocalDateTime.now().minusMinutes(10)); // simulate inactive

        Mockito.when(mockService.getAllUsers()).thenReturn(List.of(u));
        Mockito.when(mockService.setUserOffline(1L)).thenReturn(true);

        PresenceMonitor monitor = new PresenceMonitor(mockService);
        monitor.checkInactiveUsers();

        // Verify setUserOffline was called
        Mockito.verify(mockService).setUserOffline(1L);
    }
}
