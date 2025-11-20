package com.ucd.chat.userpresence.model;

import jakarta.persistence.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "users")
public class User {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long userId;

    @Column(nullable = false, unique = true)
    private String username;

    @Column(name = "password_hash", nullable = false)
    private String password; 

    private LocalDateTime accountCreatedAt;
    private LocalDateTime lastLogin;

    // Presence tracking
    private boolean online;
    private String connectedToNode; // User needs to connect to Message Service node
    private LocalDateTime lastActiveAt;

    // JPA needs default constructor
    public User() {
        this.accountCreatedAt = LocalDateTime.now();
        this.online = false;
    }

    public User(String username, String password) {
        this();
        this.username = username;
        this.password = password;
    }

    // Getters & Setters
    public Long getUserId() { return userId; }
    public void setUserId(Long userId) { this.userId = userId; }

    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    
    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }

    public boolean isOnline() { return online; } // Other services need to check this to deliever messages
    public void setOnline(boolean online) { this.online = online; } 

    public String getConnectedToNode() { return connectedToNode; } // System needs to know which node to send messages to (in multi node setups)
    public void setConnectedToNode(String connectedToNode) { this.connectedToNode = connectedToNode; } // For distributed routing

    public LocalDateTime getAccountCreatedAt() { return accountCreatedAt; } // For when you want to display account info
    public void setAccountCreatedAt(LocalDateTime accountCreatedAt) { this.accountCreatedAt = accountCreatedAt; }
    
    public LocalDateTime getLastLogin() { return lastLogin; } // Can be used for presence checks
    public void setLastLogin(LocalDateTime lastLogin) { this.lastLogin = lastLogin; }

    public LocalDateTime getLastActiveAt() { return lastActiveAt; }
    public void setLastActiveAt(LocalDateTime lastActiveAt) { this.lastActiveAt = lastActiveAt; }
}
