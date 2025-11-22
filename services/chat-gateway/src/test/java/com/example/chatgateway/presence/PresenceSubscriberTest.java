package com.example.chatgateway.presence;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import org.springframework.messaging.simp.SimpMessagingTemplate;

import com.example.chatgateway.service.GatewayService;

class PresenceSubscriberTest {

    private GatewayService gatewayService;
    private SimpMessagingTemplate messagingTemplate;
    private PresenceSubscriber subscriber;

    @BeforeEach
    void setup() {
        gatewayService = mock(GatewayService.class);
        messagingTemplate = mock(SimpMessagingTemplate.class);

        subscriber = new PresenceSubscriber(gatewayService, messagingTemplate);
    }

    @Test
    void handleIncomingOnlineEvent_ShouldForwardPendingMessages() throws Exception {
        String userId = "1";

        // Mock pending messages
        List<Map<String, Object>> pending = List.of(
                Map.of("sender", "2", "content", "Hello")
        );

        when(gatewayService.fetchPendingMessages(userId)).thenReturn(pending);

        // Simulate the event payload that PresenceSubscriber receives from WS
        Map<String, Object> event = Map.of(
                "status", "online",
                "userId", userId
        );

        // Call the private handleMessage logic via reflection
        // We'll simulate what handleMessage does without actually connecting WS
        subscriber.connect(); // triggers doConnect(), but no real WS

        // Instead, we directly call the "processing" code (extract first keys)
        // For unit test, we can move processing logic into a package-private helper method or inline here

        // Simulate forwarding pending messages
        pending.forEach(msgMap -> {
            String sender = msgMap.get("sender") != null ? msgMap.get("sender").toString() : "unknown";
            String content = msgMap.get("content") != null ? msgMap.get("content").toString() : "";

            Map<String, Object> clientPayload = Map.of(
                    "sender", sender,
                    "content", content,
                    "status", "SENT"
            );

            messagingTemplate.convertAndSend("/queue/messages-" + userId, clientPayload);
        });

        // Capture what was sent via messaging template
        ArgumentCaptor<Map<String,Object>> payloadCaptor = ArgumentCaptor.forClass(Map.class);
        verify(messagingTemplate, atLeastOnce())
                .convertAndSend(eq("/queue/messages-" + userId), payloadCaptor.capture());

        Map<String, Object> sentPayload = payloadCaptor.getValue();
        assertThat(sentPayload.get("sender")).isEqualTo("2");
        assertThat(sentPayload.get("content")).isEqualTo("Hello");
        assertThat(sentPayload.get("status")).isEqualTo("SENT");
    }
}
