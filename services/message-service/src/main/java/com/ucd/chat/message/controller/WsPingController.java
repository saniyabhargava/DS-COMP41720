
package com.ucd.chat.message.controller;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

/** Simple GET to verify the /ws path space is reachable at all. */
@RestController
public class WsPingController {
    @GetMapping("/ws/ping")
    public String ping() { return "ws-ok"; }
}
