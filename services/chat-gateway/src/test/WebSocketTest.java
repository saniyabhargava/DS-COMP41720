

import java.lang.reflect.Type;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.springframework.messaging.simp.stomp.StompFrameHandler;
import org.springframework.messaging.simp.stomp.StompHeaders;
import org.springframework.messaging.simp.stomp.StompSession;
import org.springframework.messaging.simp.stomp.StompSessionHandlerAdapter;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.messaging.WebSocketStompClient;
import org.springframework.web.socket.sockjs.client.SockJsClient;
import org.springframework.web.socket.sockjs.client.Transport;
import org.springframework.web.socket.sockjs.client.WebSocketTransport;

public class WebSocketTest {

    public static void main(String[] args) throws Exception {

        int user1Id = 1; // Alice
        int user2Id = 2; // Bob

        List<Transport> transports = List.of(new WebSocketTransport(new StandardWebSocketClient()));
        SockJsClient sockJsClient = new SockJsClient(transports);
        WebSocketStompClient stompClient = new WebSocketStompClient(sockJsClient);

        String url = "http://localhost:8080/ws"; // WebSocket endpoint

        CountDownLatch latch = new CountDownLatch(2); // wait for first messages

        StompSessionHandlerAdapter handler = new StompSessionHandlerAdapter() {
            @Override
            public void afterConnected(StompSession session, StompHeaders connectedHeaders) {
                System.out.println("Connected to WebSocket server.");

                // Subscribe user1 queue
                session.subscribe("/queue/messages-" + user1Id, createHandler("User1", latch));

                // Subscribe user2 queue
                session.subscribe("/queue/messages-" + user2Id, createHandler("User2", latch));

                // Send a message from user1 -> user2
                sendMessage(session, user1Id, user2Id, "Hello Bob! From User1");

                // Send a message from user2 -> user1
                sendMessage(session, user2Id, user1Id, "Hi Alice! From User2");
            }

            private StompFrameHandler createHandler(String userLabel, CountDownLatch latch) {
                return new StompFrameHandler() {
                    @Override
                    public Type getPayloadType(StompHeaders headers) {
                        return Map.class;
                    }

                    @Override
                    public void handleFrame(StompHeaders headers, Object payload) {
                        System.out.println(userLabel + " received: " + payload);
                        latch.countDown();
                    }
                };
            }

            private void sendMessage(StompSession session, int senderId, int recipientId, String text) {
                String json = String.format("{\"senderId\":\"%d\",\"recipientId\":\"%d\",\"message\":\"%s\"}",
                        senderId, recipientId, text);
                session.send("/app/sendMessage", json.getBytes());
                System.out.println("Sent: " + json);
            }

            @Override
            public void handleTransportError(StompSession session, Throwable exception) {
                System.err.println("Transport error: " + exception.getMessage());
            }
        };

        StompSession session = stompClient.connect(url, handler).get();

        // Wait for first messages to arrive
        latch.await(5, TimeUnit.SECONDS);

        session.disconnect();
        System.out.println("Disconnected. Test complete.");
    }
}
