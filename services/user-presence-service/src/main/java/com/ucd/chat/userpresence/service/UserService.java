package com.ucd.chat.userpresence.service;

import java.time.LocalDateTime;

import org.springframework.context.annotation.Lazy;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.stereotype.Service;

import com.ucd.chat.userpresence.model.User;
import com.ucd.chat.userpresence.repository.UserRepository;
import com.ucd.chat.userpresence.websocket.UserPresenceWebSocketHandler;
import java.util.List;

// Handles logic - what app does in response to frontend requests
// Includes logic to trigger presence change broadcasts
@Service
public class UserService {
    private final UserRepository userRepository; // JPA repository
    private final UserPresenceWebSocketHandler webSocketHandler;
    private final BCryptPasswordEncoder encoder; // Password encoder

    public UserService(UserRepository userRepository, @Lazy UserPresenceWebSocketHandler webSocketHandler,
            BCryptPasswordEncoder encoder) {
        this.userRepository = userRepository;
        this.webSocketHandler = webSocketHandler;
        this.encoder = encoder;
    }

    // User management
    public User registerUser(String username, String password) {
        // Don't allow registration without a username/password
        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            throw new IllegalArgumentException("Username and password cannot be empty.");
        }

        // Check for duplicates
        if (userRepository.findByUsername(username).isPresent()) {
            throw new IllegalArgumentException("Username already exists.");
        }

        // Create new user
        User user = new User(username, encoder.encode(password));

        return userRepository.save(user); // Save to db
    }

    public User loginUser(String username, String password) {
        // Don't allow login without a username/password
        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            throw new IllegalArgumentException("Username and password cannot be empty.");
        }

        // Find user by username & password match
        User user = userRepository.findByUsername(username)
                .orElseThrow(() -> new IllegalArgumentException("User not found"));

        if (!encoder.matches(password, user.getPassword())) {
            throw new IllegalArgumentException("Incorrect password");
        }

        if (user.isOnline()) {
            throw new IllegalStateException("User already logged in");
        }

        user.setOnline(true);
        user.setLastLogin(LocalDateTime.now());
        user.setConnectedToNode("test-node"); // Single-node deployment - would track real node id in a multi-node system
        notifyPresenceChange(user);

        return userRepository.save(user);
    }

    public boolean logoutUser(Long userId) {
        return userRepository.findById(userId)
                .map(user -> {
                    user.setOnline(false);
                    user.setConnectedToNode(null);
                    user.setLastActiveAt(LocalDateTime.now());
                    notifyPresenceChange(user);
                    userRepository.save(user);
                    return true;
                }).orElse(false);
    }

    public User getUserById(Long id) {
        return userRepository.findById(id).orElse(null);
    }

    public User getUserByUsername(String username) {
        return userRepository.findByUsername(username).orElse(null);
    }

    // Presence & node tracking
    public boolean setUserOnline(Long userId, String nodeName) {
        return userRepository.findById(userId)
                .map(user -> {
                    user.setOnline(true);
                    user.setConnectedToNode(nodeName);
                    user.setLastActiveAt(LocalDateTime.now());
                    userRepository.save(user);
                    notifyPresenceChange(user);
                    return true;
                }).orElse(false);
    }

    // Does same job as logoutUser() but is called by Message Service or presence
    // monitor if user disconnects unexpectedly or if a node fails (not when client
    // just logs out)
    public boolean setUserOffline(Long userId) {
        return userRepository.findById(userId)
                .map(user -> {
                    user.setOnline(false);
                    user.setConnectedToNode(null);
                    user.setLastActiveAt(LocalDateTime.now());
                    notifyPresenceChange(user);
                    userRepository.save(user);
                    return true;
                }).orElse(false);
    }

    public Boolean isUserOnline(Long userId) {
        return userRepository.findById(userId)
                .map(User::isOnline)
                .orElse(null);
    }

    public String getConnectedNode(Long userId) {
        return userRepository.findById(userId)
                .map(User::getConnectedToNode)
                .orElse(null);
    }

    public boolean updateLastActive(Long userId) {
        return userRepository.findById(userId)
                .map(user -> {
                    user.setLastActiveAt(LocalDateTime.now());
                    userRepository.save(user);
                    return true;
                }).orElse(false);
    }

    public List<User> getAllUsers() {
        return userRepository.findAll();
    }

    // Helper for broadchasting presence changes
    private void notifyPresenceChange(User user) {
        webSocketHandler.broadcastPresenceStatus(user);
    }
}
