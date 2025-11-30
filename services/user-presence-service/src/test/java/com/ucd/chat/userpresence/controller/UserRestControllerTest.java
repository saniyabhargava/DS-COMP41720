package com.ucd.chat.userpresence.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ucd.chat.userpresence.model.User;
import com.ucd.chat.userpresence.service.UserService;
import com.ucd.chat.userpresence.config.TestSecurityConfig;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.util.Map;

import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(UserRestController.class) // Tests only controller layer
@Import(TestSecurityConfig.class) // Import test security config for mock authentication
class UserRestControllerTest {

    @Autowired
    private MockMvc mockMvc; // Allows sending HTTP-like requests to controller without starting server

    @MockBean
    private UserService userService; // Mock service layer to isolate controller tests

    private final ObjectMapper mapper = new ObjectMapper(); // Converts objects to/from JSON

    // Registration endpoint tests
    // Test successful registration
    @Test
    void registerUser_success() throws Exception {
        User user = new User("alice", "password");
        user.setUserId(1L);

        // Simulate service returning a newly registered user
        when(userService.registerUser("alice", "pass")).thenReturn(user);

        mockMvc.perform(post("/api/user/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "pass"
                        ))))
                .andExpect(status().isOk()) // Expect HTTP 200 OK
                .andExpect(jsonPath("$.username").value("alice")); // Response contains registered username
    }

    // Test registration failure - duplicate username
    @Test
    void registerUser_error() throws Exception {
        when(userService.registerUser("alice", "pass"))
                .thenThrow(new IllegalArgumentException("Username exists")); // Simulate exception

        mockMvc.perform(post("/api/user/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "pass"
                        ))))
                .andExpect(status().isBadRequest()) // Controller maps exception to 400 Bad Request
                .andExpect(jsonPath("$.error").value("Username exists")); // Response contains error message
    }

    // Login endpoint tests
    // Test successful login
    @Test
    void loginUser_success() throws Exception {
        User user = new User("alice", "encoded");
        user.setUserId(1L);

        // Simulate service returning logged-in user
        when(userService.loginUser("alice", "pass")).thenReturn(user);

        mockMvc.perform(post("/api/user/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "pass"
                        ))))
                .andExpect(status().isOk()) // Expect HTTP 200 OK
                .andExpect(jsonPath("$.username").value("alice")); // Response contains registered username
    }

    // Test login with wrong password
    @Test
    void loginUser_wrongPassword() throws Exception {
        // Service throws exception on wrong password
        when(userService.loginUser("alice", "wrong"))
                .thenThrow(new IllegalArgumentException("Incorrect password"));

        mockMvc.perform(post("/api/user/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "wrong"
                        ))))
                .andExpect(status().isBadRequest()) // Controller maps exception to 400 Bad Request
                .andExpect(jsonPath("$.error").value("Incorrect password")); // Response contains error message
    }

    // Test login when user already online
    @Test
    void loginUser_alreadyOnline() throws Exception {
        // Service throws exception if user already logged in
        when(userService.loginUser("alice", "pass"))
                .thenThrow(new IllegalStateException("User already logged in"));

        mockMvc.perform(post("/api/user/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "pass"
                        ))))
                .andExpect(status().isUnauthorized()) // Controller maps exception to 400 Bad Request
                .andExpect(jsonPath("$.error").value("User already logged in")); // Response contains error message
    }

    // Logout endpoint tests
    // Test successful logout
    @Test
    void logoutUser_success() throws Exception {
        when(userService.logoutUser(1L)).thenReturn(true);

        mockMvc.perform(post("/api/user/logout/1"))
                .andExpect(status().isOk()); // 200 OK if logout succeeded
    }

    // Test logout when user not found
    @Test
    void logoutUser_notFound() throws Exception {
        when(userService.logoutUser(99L)).thenReturn(false);

        mockMvc.perform(post("/api/user/logout/99"))
                .andExpect(status().isNotFound()); // 404 if user not found
    }
    
    // Set online/offline endpoint tests
    // Set user online successfully
    @Test
    void setUserOnline_success() throws Exception {
        when(userService.setUserOnline(1L, "node1")).thenReturn(true);

        mockMvc.perform(post("/api/user/set-online/1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of("nodeName", "node1"))))
                .andExpect(status().isOk())
                .andExpect(content().string("true")); // Returns "true" as string
    }

    // Set user offline successfully
    @Test
    void setUserOffline_success() throws Exception {
        when(userService.setUserOffline(1L)).thenReturn(true);

        mockMvc.perform(post("/api/user/set-offline/1"))
                .andExpect(status().isOk())
                .andExpect(content().string("true")); // Returns "true" as string
    }

    // Check online status endpoint tests
    @Test
    void isUserOnline_returnsStatus() throws Exception {
        when(userService.isUserOnline(1L)).thenReturn(true);

        mockMvc.perform(get("/api/user/online/1"))
                .andExpect(status().isOk())
                .andExpect(content().string("true")); // Returns "true" as string
    }

    @Test
    void isUserOnline_userNotFound() throws Exception {
        when(userService.isUserOnline(1L)).thenReturn(null);

        mockMvc.perform(get("/api/user/online/1"))
                .andExpect(status().isNotFound()); // 404 if user not found
    }

    // Get connected node endpoint tests
    @Test
    void getConnectedNode_returnsNode() throws Exception {
        when(userService.getConnectedNode(1L)).thenReturn("node1");

        mockMvc.perform(get("/api/user/node/1"))
                .andExpect(status().isOk())
                .andExpect(content().string("node1"));
    }

    @Test
    void getConnectedNode_userNotFound() throws Exception {
        when(userService.getConnectedNode(1L)).thenReturn(null);

        mockMvc.perform(get("/api/user/node/1"))
                .andExpect(status().isNotFound()); // 404 if user not found
    }

    // Update last active endpoint tests
    @Test
    void updateLastActive_success() throws Exception {
        when(userService.updateLastActive(1L)).thenReturn(true);

        mockMvc.perform(post("/api/user/active/1"))
                .andExpect(status().isOk())
                .andExpect(content().string("true")); // Returns "true" as string
    }

    @Test
    void updateLastActive_userNotFound() throws Exception {
        when(userService.updateLastActive(1L)).thenReturn(false);

        mockMvc.perform(post("/api/user/active/1"))
                .andExpect(status().isNotFound()); // 404 if user not found
    }
}
