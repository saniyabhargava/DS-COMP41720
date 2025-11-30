package com.ucd.chat.message.ws;

import org.junit.jupiter.api.Test;
import org.springframework.web.socket.WebSocketSession;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class SessionRegistryTest {

    @Test
    void add_remove_tracksGatewaySessions() {
        SessionRegistry registry = new SessionRegistry();
        WebSocketSession s1 = mock(WebSocketSession.class);
        WebSocketSession s2 = mock(WebSocketSession.class);

        assertThat(registry.hasGateway()).isFalse();

        registry.add(s1);
        registry.add(s2);

        Set<WebSocketSession> sessions = registry.sessions();
        assertThat(sessions).containsExactlyInAnyOrder(s1, s2);
        assertThat(registry.hasGateway()).isTrue();

        registry.remove(s1);
        assertThat(registry.sessions()).containsExactly(s2);

        registry.remove(s2);
        assertThat(registry.hasGateway()).isFalse();
    }
}
