package com.ucd.chat.userpresence.model;

import java.time.LocalDateTime;

public class User {
    private Long userId;
    private String username;
    private String password; // Plain text for testing, switch to passwordHash later - use BCryptPasswordEncoder in Spring Security
    // private String email;
    private LocalDateTime accountCreatedAt;
    private LocalDateTime lastLogin;

    // Presence tracking
    private boolean online;
    private String connectedToNode; // User needs to connect to Message Service node
    private LocalDateTime lastActiveAt;

    public User(Long userId, String username, String password) { // add String email later
        this.userId = userId;
        this.username = username;
        this.password = password;
        // this.email = email;
        this.accountCreatedAt = LocalDateTime.now();
        this.lastLogin = null; // User needs to login first
        this.online = false; // User is offline until connected
        this.connectedToNode = null; // User not connected to Message Service node yet
        this.lastActiveAt = null; // No user activity yet
    }

    // Getters & Setters
    public Long getUserId() { return userId; }
    public void setUserId(Long userId) { this.userId = userId; }

    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }

    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }

    // public String getEmail() { return email; }
    // public void setEmail(String email) { this.email = email; }

    public LocalDateTime getAccountCreatedAt() { return accountCreatedAt; } // For when you want to display account info
    public void setAccountCreatedAt(LocalDateTime accountCreatedAt) { this.accountCreatedAt = accountCreatedAt; } // Loading users from db

    public LocalDateTime getLastLogin() { return lastLogin; } // Can be used for presence checks
    public void setLastLogin(LocalDateTime lastLogin) { this.lastLogin = lastLogin; }

    public boolean isOnline() { return online; } // Other services need to check this to deliever messages
    public void setOnline(boolean online) { this.online = online; }

    public String getConnectedToNode() { return connectedToNode; } // System needs to know which node to send messages to
    public void setConnectedToNode(String connectedToNode) { this.connectedToNode = connectedToNode; } // For distributed routing

    public LocalDateTime getLastActiveAt() { return lastActiveAt; }
    public void setLastActiveAt(LocalDateTime lastActiveAt) { this.lastActiveAt = lastActiveAt; }
}
