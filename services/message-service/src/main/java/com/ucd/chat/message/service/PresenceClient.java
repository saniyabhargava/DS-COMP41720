package com.ucd.chat.message.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import java.util.*;

@Service
public class PresenceClient {
    private final RestTemplate http = new RestTemplate();

    @Value("${user.presence.service.url:http://localhost:8082}")
    private String userUrl;

    public List<Map<String,Object>> getOnlineUsers() {
        try {
            return http.getForObject(userUrl + "/users/online", List.class);
        } catch (Exception e) {
            System.out.println("⚠️  Presence service unreachable: " + e.getMessage());
            return Collections.emptyList();
        }
    }
}
