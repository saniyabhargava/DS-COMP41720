package com.ucd.chat.userpresence.service;

import com.ucd.chat.userpresence.model.User;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

// Handles logic - what app does in response to frontend requests
@Service
public class UserService {
    private final Map<Long, User> users = new HashMap<>(); // Map user to id (in memory-storage), later switch to db
    private final AtomicLong idGenerator = new AtomicLong(1); // Unique id generation for concurrent requests


    // User management
    public User registerUser(String username, String password) { // Can later add email
        long newId = idGenerator.getAndIncrement();
        User newUser = new User(newId, username, password);
        users.put(newId, newUser);
        return newUser; // User object
    }

    public User loginUser(String username, String password) {
        // Find user by username & password match
        for (User user: users.values()) {
            if (user.getUsername().equals(username)) {
                // Check password (later switch to passwordHash)
                if (user.getPassword().equals(password)) {
                    user.setOnline(true);
                    user.setLastLogin(LocalDateTime.now());
                    // Connect to node for message routing
                    // Node hardcoded for now
                    user.setConnectedToNode("test-node");
                    return user;
                } else {
                    // Don't log the user in - wrong password
                    return null;
                }
            }
        }
        // User not found
        return null;
    }

    public boolean logoutUser(Long userId) {
        User user = users.get(userId);
        if (user != null) {
            user.setOnline(false);
            user.setConnectedToNode(null);
            user.setLastActiveAt(LocalDateTime.now());
            return true;
        }
        return false;
    }

    public User getUserById(Long userId) {
        return users.get(userId);
    }

    public User getUserByUsername(String username) {
        for (User user : users.values()) {
            if (user.getUsername().equals(username)) {
                return user;
            }
        }
        return null;
    }

    // Presence & node tracking
    public boolean setUserOnline(Long userId, String nodeName) {
        User user = users.get(userId);
        if (user != null) {
            user.setOnline(true);
            user.setConnectedToNode(nodeName);
            user.setLastActiveAt(LocalDateTime.now());
            return true;
        }
        return false;
    }

    // Does same job as logoutUser() but is called by Message Service or presence monitor if user disconnects unexpectedly or if a node fails (not when client just logs out)
    public boolean setUserOffline(Long userId) {
        User user = users.get(userId);
        if (user != null) {
            user.setOnline(false);
            user.setConnectedToNode(null);
            user.setLastActiveAt(LocalDateTime.now());
            return true;
        }
        return false;
    }

    public Boolean isUserOnline(Long userId) {
        User user = users.get(userId);
        if (user == null) {
            return null; // User was not found
        }
        return user.isOnline();
    }
    
    public String getConnectedNode(Long userId) {
        User user = users.get(userId);
        return (user != null) ? user.getConnectedToNode() : null;
    }

    public boolean updateLastActive(Long userId) {
        User user = users.get(userId);
        if (user != null) {
            user.setLastActiveAt(LocalDateTime.now());
            return true;
        }
        return false;
    }
}
