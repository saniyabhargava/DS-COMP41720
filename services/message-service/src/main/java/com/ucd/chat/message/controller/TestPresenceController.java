package com.ucd.chat.message.controller;

import com.ucd.chat.message.service.PresenceSubscriber;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;

/**
 * Test-only endpoints for toggling presence for local testing on my PC. Enabled only with profile "local-test".
 */
@Profile("local-test")
@RestController
@RequestMapping("/test/presence")
public class TestPresenceController {

    private final PresenceSubscriber presence;

    public TestPresenceController(PresenceSubscriber presence) {
        this.presence = presence;
    }

    @PostMapping("/online/{userId}")
    public void setOnline(@PathVariable("userId") String userId) {
        presence.setOnlineForTest(userId);
    }

    @PostMapping("/offline/{userId}")
    public void setOffline(@PathVariable("userId") String userId) {
        presence.setOfflineForTest(userId);
    }
}
