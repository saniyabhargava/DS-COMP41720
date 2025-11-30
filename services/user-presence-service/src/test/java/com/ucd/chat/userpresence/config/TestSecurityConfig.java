package com.ucd.chat.userpresence.config;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.SecurityFilterChain;

@TestConfiguration
public class TestSecurityConfig {

    @Bean
    public SecurityFilterChain filterChain(HttpSecurity http) throws Exception {
        http
            .csrf(csrf -> csrf.disable()) // Turn off CSRF for testing
            // Allow all requests without authentication for testing
            .authorizeHttpRequests(auth -> auth.anyRequest().permitAll());
        return http.build(); // Set up security rules
    }
}
