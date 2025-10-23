package com.ucd.chat.userpresence.service;

import com.ucd.chat.userpresence.model.User;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class UserService {
    private final Map<Long, User> users = new HashMap<>();
    private final AtomicLong idGenerator = new AtomicLong(1);

    public User registerUser(String username, String password) {
        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            throw new IllegalArgumentException("Username and password cannot be empty.");
        }
        for (User existing : users.values()) {
            if (existing.getUsername().equalsIgnoreCase(username)) {
                throw new IllegalArgumentException("Username already exists.");
            }
        }
        long id = idGenerator.getAndIncrement();
        User user = new User(id, username, password);
        users.put(id, user);
        return user;
    }

    public User loginUser(String username, String password) {
        if (username == null || username.isBlank() || password == null || password.isBlank()) {
            throw new IllegalArgumentException("Username and password cannot be empty.");
        }
        for (User u : users.values()) {
            if (u.getUsername().equalsIgnoreCase(username)) {
                if (u.isOnline()) throw new IllegalStateException("User already logged in.");
                if (!u.getPassword().equals(password)) throw new IllegalArgumentException("Incorrect password.");
                u.setOnline(true);
                u.setLastLogin(LocalDateTime.now());
                u.setConnectedToNode("test-node");
                return u;
            }
        }
        throw new IllegalArgumentException("User not found.");
    }

    public boolean logoutUser(Long userId) {
        User u = users.get(userId);
        if (u != null) {
            u.setOnline(false);
            u.setConnectedToNode(null);
            u.setLastActiveAt(LocalDateTime.now());
            return true;
        }
        return false;
    }

    public User getUserById(Long id) { return users.get(id); }

    public User getUserByUsername(String username) {
        for (User u : users.values()) {
            if (u.getUsername().equalsIgnoreCase(username)) return u;
        }
        return null;
    }

    public boolean setUserOnline(Long userId, String nodeName) {
        User u = users.get(userId);
        if (u != null) {
            u.setOnline(true);
            u.setConnectedToNode(nodeName);
            u.setLastActiveAt(LocalDateTime.now());
            return true;
        }
        return false;
    }

    public boolean setUserOffline(Long userId) {
        User u = users.get(userId);
        if (u != null) {
            u.setOnline(false);
            u.setConnectedToNode(null);
            u.setLastActiveAt(LocalDateTime.now());
            return true;
        }
        return false;
    }

    public Boolean isUserOnline(Long userId) {
        User u = users.get(userId);
        return (u != null) ? u.isOnline() : null;
    }

    public String getConnectedNode(Long userId) {
        User u = users.get(userId);
        return (u != null) ? u.getConnectedToNode() : null;
    }

    public boolean updateLastActive(Long userId) {
        User u = users.get(userId);
        if (u != null) {
            u.setLastActiveAt(LocalDateTime.now());
            return true;
        }
        return false;
    }
}
