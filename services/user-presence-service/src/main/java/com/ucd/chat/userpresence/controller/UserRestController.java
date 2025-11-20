package com.ucd.chat.userpresence.controller;

import com.ucd.chat.userpresence.model.User;
import com.ucd.chat.userpresence.service.UserService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

// Passes HTTP requests from frontend to service layer with needed info, returns response
@RestController
@RequestMapping("/api/user")
public class UserRestController {

    private final UserService userService;

    public UserRestController(UserService userService) {
        this.userService = userService;
    }

    // Endpoints
    @PostMapping("/register")
    public ResponseEntity<?> registerUser(@RequestBody Map<String, String> request) { // Spring converts JSON request
                                                                                      // like username:alice,
                                                                                      // password:pass123 into Java
                                                                                      // object/Map called request
        try {
            // Pull needed values from map to pass them to service layer
            String username = request.get("username");
            String password = request.get("password");

            // Call service layer to register user
            User newUser = userService.registerUser(username, password);
            newUser.setPassword(null); // remove password before sending back

            // Spring converts User object into JSON for client
            return ResponseEntity.ok(newUser);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @PostMapping("/login")
    public ResponseEntity<?> loginUser(@RequestBody Map<String, String> request) { // ? means endpoint can return either
                                                                                   // User or error message
        try {
            String username = request.get("username");
            String password = request.get("password");

            User user = userService.loginUser(username, password);
            user.setPassword(null);

            return ResponseEntity.ok(user);
        } catch (IllegalArgumentException e) {
            return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Map.of("error", e.getMessage()));
        } catch (IllegalStateException e) {
            return ResponseEntity.status(HttpStatus.UNAUTHORIZED).body(Map.of("error", e.getMessage()));
        }
    }

    @PostMapping("/logout/{id}")
    public ResponseEntity<Void> logoutUser(@PathVariable("id") Long userId) {
        boolean loggedOut = userService.logoutUser(userId);

        if (!loggedOut) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok().build(); // Returns 200 OK with no body
    }

    // Get user by id
    @GetMapping("/{id}")
    public ResponseEntity<User> getUserById(@PathVariable("id") Long userId) {
        User user = userService.getUserById(userId);
        if (user == null) {
            return ResponseEntity.notFound().build(); // 404
        }

        return ResponseEntity.ok(user);
    }

    // Get user by username
    @GetMapping("/username/{username}")
    public ResponseEntity<User> getUserByUsername(@PathVariable("username") String username) {
        User user = userService.getUserByUsername(username);

        if (user == null) {
            return ResponseEntity.notFound().build(); // 404
        }

        return ResponseEntity.ok(user);
    }

    // Set user online
    @PostMapping("/set-online/{id}")
    public ResponseEntity<Boolean> setUserOnline(@PathVariable("id") String userIdStr,
            @RequestBody Map<String, String> request) {
        System.out.println("Received set-online request for id=" + userIdStr);
        if ("null".equals(userIdStr)) {
            return ResponseEntity.badRequest().body(false);
        }
        Long userId = Long.valueOf(userIdStr);
        String nodeName = request.get("nodeName");
        boolean updatedStatus = userService.setUserOnline(userId, nodeName);

        if (!updatedStatus) {
            return ResponseEntity.notFound().build();
        }

        return ResponseEntity.ok(true);
    }

    // Set user offline
    @PostMapping("/set-offline/{id}")
    public ResponseEntity<Boolean> setUserOffline(@PathVariable("id") String userIdStr) {
        if ("null".equals(userIdStr)) {
            return ResponseEntity.badRequest().body(false);
        }
        Long userId = Long.valueOf(userIdStr);
        boolean updatedStatus = userService.setUserOffline(userId);
        if (!updatedStatus)
            return ResponseEntity.notFound().build();
        return ResponseEntity.ok(true);
    }

    @GetMapping("/online/{id}")
    public ResponseEntity<Boolean> isUserOnline(@PathVariable("id") String userIdStr) {
        try {
            Long userId = Long.parseLong(userIdStr);
            Boolean online = userService.isUserOnline(userId);
            if (online == null)
                return ResponseEntity.notFound().build();
            return ResponseEntity.ok(online);
        } catch (NumberFormatException e) {
            return ResponseEntity.badRequest().body(false);
        }
    }

    // Check which node user is connected to (for multi-node setup)
    @GetMapping("/node/{id}")
    public ResponseEntity<String> getConnectedNode(@PathVariable("id") String userIdStr) {
        if ("null".equals(userIdStr)) {
            return ResponseEntity.badRequest().body("Invalid userId");
        }
        Long userId = Long.valueOf(userIdStr);
        String node = userService.getConnectedNode(userId);
        if (node == null)
            return ResponseEntity.notFound().build();
        return ResponseEntity.ok(node);
    }

    // Get full user presence information (online status, connected node, last
    // active time)
    @GetMapping("/presence/{id}")
    public ResponseEntity<?> getUserPresence(@PathVariable("id") String userIdStr) {
        if ("null".equals(userIdStr)) {
            return ResponseEntity.badRequest().body(Map.of("error", "Invalid userId"));
        }
        Long userId = Long.valueOf(userIdStr);
        User user = userService.getUserById(userId);
        if (user == null)
            return ResponseEntity.notFound().build();

        return ResponseEntity.ok(Map.of(
                "online", user.isOnline(),
                "node", user.getConnectedToNode(),
                "lastActive", user.getLastActiveAt()));
    }

    // Update last active time
    @PostMapping("/active/{id}")
    public ResponseEntity<Boolean> updateLastActive(@PathVariable("id") String userIdStr) {
        if ("null".equals(userIdStr)) {
            return ResponseEntity.badRequest().body(false);
        }
        Long userId = Long.valueOf(userIdStr);
        boolean updatedStatus = userService.updateLastActive(userId);
        if (!updatedStatus)
            return ResponseEntity.notFound().build();
        return ResponseEntity.ok(true);
    }

    // Check service is alive
    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("User-presence service is healthy.");
    }
}
