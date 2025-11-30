package com.ucd.chat.userpresence.service;

import com.ucd.chat.userpresence.model.User;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

@Service
public class PresenceMonitor {

    private final UserService userService;

    // After 5 mins of inactivity mark user offline
    private static final Duration TIMEOUT = Duration.ofMinutes(5);

    public PresenceMonitor(UserService userService) {
        this.userService = userService;
    }

    // Run every 1 minute
    @Scheduled(fixedRate = 60000)
    public void checkInactiveUsers() {
        List<User> allUsers = userService.getAllUsers(); // Get all users from service
        LocalDateTime now = LocalDateTime.now();

        for (User user : allUsers) {
            // Only check users who are online and have a last active time
            if (user.isOnline() && user.getLastActiveAt() != null) {
                Duration inactive = Duration.between(user.getLastActiveAt(), now);
                if (inactive.compareTo(TIMEOUT) > 0) {
                    userService.setUserOffline(user.getUserId()); // Mark user offline
                    System.out.println("Marked user offline due to inactivity: " + user.getUsername());
                }
            }
        }
    }
}
