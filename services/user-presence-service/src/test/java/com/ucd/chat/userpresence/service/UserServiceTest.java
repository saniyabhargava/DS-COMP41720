package com.ucd.chat.userpresence.service;

import com.ucd.chat.userpresence.model.User;
import com.ucd.chat.userpresence.repository.UserRepository;
import com.ucd.chat.userpresence.websocket.UserPresenceWebSocketHandler;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class UserServiceTest {

    @Mock
    private UserRepository userRepository;

    @Mock
    private UserPresenceWebSocketHandler webSocketHandler;

    @Mock
    private BCryptPasswordEncoder encoder;

    @InjectMocks
    private UserService userService;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
    }

    // User registration tests
    // Successful registration test
    @Test
    void registerUser_success() {

        when(userRepository.findByUsername("alice")).thenReturn(Optional.empty());
        when(encoder.encode("pass")).thenReturn("encoded");
        when(userRepository.save(any(User.class))).thenAnswer(i -> i.getArgument(0));

        User user = userService.registerUser("alice", "pass");

        assertEquals("alice", user.getUsername());
        assertEquals("encoded", user.getPassword());
        verify(userRepository).save(any(User.class));
    }

    // Username duplication test
    @Test
    void registerUser_duplicateUsername_throwsException() {
        when(userRepository.findByUsername("alice"))
                .thenReturn(Optional.of(new User()));

        assertThrows(IllegalArgumentException.class,
                () -> userService.registerUser("alice", "pass"));
    }

    // User login tests
    // Successful login test
    @Test
    void loginUser_success() {
        User user = new User("alice", "encoded");
        user.setUserId(1L);

        when(userRepository.findByUsername("alice")).thenReturn(Optional.of(user));
        when(encoder.matches("pass", "encoded")).thenReturn(true);
        when(userRepository.save(any(User.class))).thenAnswer(i -> i.getArgument(0));

        User loggedIn = userService.loginUser("alice", "pass");

        assertTrue(loggedIn.isOnline());
        assertNotNull(loggedIn.getLastLogin());
        verify(webSocketHandler).broadcastPresenceStatus(any(User.class));
    }

    // Incorrect password test
    @Test
    void loginUser_incorrectPassword_throws() {
        User user = new User("alice", "encoded");

        when(userRepository.findByUsername("alice")).thenReturn(Optional.of(user));
        when(encoder.matches("wrong", "encoded")).thenReturn(false);

        assertThrows(IllegalArgumentException.class,
                () -> userService.loginUser("alice", "wrong"));
    }

    // User already logged in test
    @Test
    void loginUser_alreadyOnline_throws() {
        User user = new User("alice", "encoded");
        user.setOnline(true);

        when(userRepository.findByUsername("alice")).thenReturn(Optional.of(user));
        when(encoder.matches("pass", "encoded")).thenReturn(true);

        assertThrows(IllegalStateException.class,
                () -> userService.loginUser("alice", "pass"));
    }

    // User logout tests
    // Successful logout
    @Test
    void logoutUser_success() {
        User user = new User("alice", "encoded");

        when(userRepository.findById(1L)).thenReturn(Optional.of(user));

        boolean result = userService.logoutUser(1L);

        assertTrue(result);
        assertFalse(user.isOnline());
        verify(webSocketHandler).broadcastPresenceStatus(any(User.class));
    }

    // User not found
    @Test
    void logoutUser_notFound() {
        when(userRepository.findById(99L)).thenReturn(Optional.empty());
        assertFalse(userService.logoutUser(99L));
    }

    // Successful set user online
    @Test
    void setUserOnline_success() {
        User user = new User("bob", "encoded");
        when(userRepository.findById(2L)).thenReturn(Optional.of(user));
        when(userRepository.save(any(User.class))).thenAnswer(i -> i.getArgument(0));

        boolean result = userService.setUserOnline(2L, "node1");

        assertTrue(result);
        assertTrue(user.isOnline());
        assertEquals("node1", user.getConnectedToNode());
        assertNotNull(user.getLastActiveAt());
        verify(webSocketHandler).broadcastPresenceStatus(user);
    }

    // Successful set user offline
    @Test
    void setUserOffline_success() {
        User user = new User("bob", "encoded");
        user.setOnline(true);
        when(userRepository.findById(2L)).thenReturn(Optional.of(user));
        when(userRepository.save(any(User.class))).thenAnswer(i -> i.getArgument(0));

        boolean result = userService.setUserOffline(2L);

        assertTrue(result);
        assertFalse(user.isOnline());
        assertNull(user.getConnectedToNode());
        assertNotNull(user.getLastActiveAt());
        verify(webSocketHandler).broadcastPresenceStatus(user);
    }

    // Check if user online
    @Test
    void isUserOnline_returnsStatus() {
        User user = new User();
        user.setOnline(true);
        when(userRepository.findById(3L)).thenReturn(Optional.of(user));

        Boolean status = userService.isUserOnline(3L);

        assertTrue(status);
    }

    // Check node connection
    @Test
    void getConnectedNode_returnsNode() {
        User user = new User();
        user.setConnectedToNode("node1");
        when(userRepository.findById(3L)).thenReturn(Optional.of(user));

        String node = userService.getConnectedNode(3L);

        assertEquals("node1", node);
    }

    // Check last active status
    @Test
    void updateLastActive_success() {
        User user = new User();
        when(userRepository.findById(4L)).thenReturn(Optional.of(user));
        when(userRepository.save(any(User.class))).thenAnswer(i -> i.getArgument(0));

        boolean result = userService.updateLastActive(4L);

        assertTrue(result);
        assertNotNull(user.getLastActiveAt());
    }
}
