package com.ucd.chat.userpresence.controller;

import com.ucd.chat.userpresence.model.User;
import com.ucd.chat.userpresence.service.UserService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/user")
public class UserController {
    private final UserService userService;
    public UserController(UserService userService) { this.userService = userService; }

    @PostMapping("/register")
    public ResponseEntity<?> registerUser(@RequestBody Map<String, String> request) { // Spring converts JSON request
                                                                                      // like username:alice,
                                                                                      // password:pass123 into Java
                                                                                      // object/Map called request
        try {
            User newUser = userService.registerUser(request.get("username"), request.get("password"));
            return ResponseEntity.ok(newUser);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @PostMapping("/login")
    public ResponseEntity<?> loginUser(@RequestBody Map<String, String> request) { // ? means endpoint can return either
                                                                                   // User or error message
        try {
            User user = userService.loginUser(request.get("username"), request.get("password"));
            return ResponseEntity.ok(user);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Map.of("error", e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).body(Map.of("error", e.getMessage()));
        }
    }

    @PostMapping("/logout/{id}")
    public ResponseEntity<Void> logoutUser(@PathVariable("id") Long userId) {
        return userService.logoutUser(userId) ? ResponseEntity.ok().build() : ResponseEntity.notFound().build();
    }

    @GetMapping("/{id}")
    public ResponseEntity<User> getUserById(@PathVariable("id") Long userId) {
        User u = userService.getUserById(userId);
        return (u != null) ? ResponseEntity.ok(u) : ResponseEntity.notFound().build();
    }

    @GetMapping("/username/{username}")
    public ResponseEntity<User> getUserByUsername(@PathVariable("username") String username) {
        User user = userService.getUserByUsername(username);

        if (user == null) {
            return ResponseEntity.notFound().build(); // 404
        }

        return ResponseEntity.ok(user);
    }

    @PostMapping("/set-online/{id}")
    public ResponseEntity<Boolean> setUserOnline(@PathVariable("id") Long userId,
            @RequestBody Map<String, String> request) {
        String nodeName = request.get("nodeName");
        boolean updatedStatus = userService.setUserOnline(userId, nodeName);

        if (!updatedStatus) {
            return ResponseEntity.notFound().build(); // 404 if user not found
        }

        return ResponseEntity.ok().build();
    }

    // Set user offline
    @PostMapping("/set-offline/{id}")
    public ResponseEntity<Boolean> setUserOffline(@PathVariable("id") Long userId) {
        boolean updatedStatus = userService.setUserOffline(userId);

        if (!updatedStatus) {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok().build();
    }

    @GetMapping("/online/{id}")
    public ResponseEntity<Boolean> isUserOnline(@PathVariable("id") Long userId) {
        Boolean online = userService.isUserOnline(userId);

        if (online == null) {
            return ResponseEntity.notFound().build(); // 404 if user not found
        }

        return ResponseEntity.ok(online);
    }

    // Check which node user is connected to
    @GetMapping("/node/{id}")
    public ResponseEntity<String> getConnectedNode(@PathVariable("id") Long userId) {
        String node = userService.getConnectedNode(userId);

        if (node == null) {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok(node);
    }

    // Get full user presence information (online status, connected node, last active time)
    @GetMapping("/presence/{id}")
    public ResponseEntity<?> getUserPresence(@PathVariable("id") Long userId) {
        User user = userService.getUserById(userId);
        if (user == null) {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok(Map.of(
            "online", user.isOnline(),
            "node", user.getConnectedToNode(),
            "lastActive", user.getLastActiveAt()
        ));
    }

    // Update last active time
    @PostMapping("/active/{id}")
    public ResponseEntity<Boolean> updateLastActive(@PathVariable("id") Long userId) {
        boolean updatedStatus = userService.updateLastActive(userId);

        if (!updatedStatus) {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok().build();
    }

    // Check service is alive
    @GetMapping("/health")
    public ResponseEntity<String> health() { return ResponseEntity.ok("User-presence service is healthy."); }
}
