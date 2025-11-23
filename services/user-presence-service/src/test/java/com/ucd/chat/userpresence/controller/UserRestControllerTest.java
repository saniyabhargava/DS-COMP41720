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
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(UserRestController.class)
@Import(TestSecurityConfig.class)
class UserRestControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private UserService userService;

    private final ObjectMapper mapper = new ObjectMapper();

    // User registration endpoint tests
    @Test
    void registerUser_success() throws Exception {
        User user = new User("alice", "password");
        user.setUserId(1L);

        when(userService.registerUser("alice", "pass")).thenReturn(user);

        mockMvc.perform(post("/api/user/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "pass"
                        ))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.username").value("alice"));
    }

    @Test
    void registerUser_error() throws Exception {
        when(userService.registerUser("alice", "pass"))
                .thenThrow(new IllegalArgumentException("Username exists"));

        mockMvc.perform(post("/api/user/register")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "pass"
                        ))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Username exists"));
    }

    // User login endpoint tests
    @Test
    void loginUser_success() throws Exception {
        User user = new User("alice", "encoded");
        user.setUserId(1L);

        when(userService.loginUser("alice", "pass")).thenReturn(user);

        mockMvc.perform(post("/api/user/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "pass"
                        ))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.username").value("alice"));
    }

    @Test
    void loginUser_wrongPassword() throws Exception {
        when(userService.loginUser("alice", "wrong"))
                .thenThrow(new IllegalArgumentException("Incorrect password"));

        mockMvc.perform(post("/api/user/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of(
                                "username", "alice",
                                "password", "wrong"
                        ))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("Incorrect password"));
    }
}
