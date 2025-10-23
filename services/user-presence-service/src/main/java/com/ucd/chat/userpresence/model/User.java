package com.ucd.chat.userpresence.model;

import java.time.LocalDateTime;

public class User {
    private Long userId;
    private String username;
    private String password;

    private boolean online;
    private String connectedToNode;

    private LocalDateTime accountCreatedAt;
    private LocalDateTime lastLogin;
    private LocalDateTime lastActiveAt;

    public User(Long userId, String username, String password) {
        this.userId = userId;
        this.username = username;
        this.password = password;
        this.accountCreatedAt = LocalDateTime.now();
        this.online = false;
    }

    public Long getUserId() { return userId; }
    public void setUserId(Long userId) { this.userId = userId; }

    public String getUsername() { return username; }
    public String getPassword() { return password; }

    public boolean isOnline() { return online; }
    public void setOnline(boolean online) { this.online = online; }

    public String getConnectedToNode() { return connectedToNode; }
    public void setConnectedToNode(String connectedToNode) { this.connectedToNode = connectedToNode; }

    public LocalDateTime getAccountCreatedAt() { return accountCreatedAt; }
    public LocalDateTime getLastLogin() { return lastLogin; }
    public void setLastLogin(LocalDateTime lastLogin) { this.lastLogin = lastLogin; }

    public LocalDateTime getLastActiveAt() { return lastActiveAt; }
    public void setLastActiveAt(LocalDateTime lastActiveAt) { this.lastActiveAt = lastActiveAt; }
}
