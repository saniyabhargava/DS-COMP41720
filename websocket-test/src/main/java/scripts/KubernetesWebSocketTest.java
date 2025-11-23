package scripts;

import jakarta.websocket.*;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;

/**
 * Test script for demonstrating WebSocket connectivity & scalability, fault tolerance, and load balancing
 * of the distributed chat system on Kubernetes.
 */
@ClientEndpoint
public class KubernetesWebSocketTest {
    private Session session; // WebSocket connection
    private String clientId;

    // Assign client id
    public KubernetesWebSocketTest (String clientId) {
        this.clientId = clientId;
    }

    // Automatically called when Websocket connection opened
    @OnOpen
    public void onOpen(Session session) {
        this.session = session; // Save session for sending messages later
        System.out.println("[" + clientId + "] Connected");
    }

    // Automatically called when message received from server
    @OnMessage
    public void onMessage(String message) {
        System.out.println("[" + clientId + "] Received: " + message);
    }

    // Automatically called when Websocket connection is closed
    @OnClose
    public void onClose(Session session, CloseReason reason) {
        System.out.println("[" + clientId + "] Disconnected: " + reason);
    }

    // Sends message to server via WebSocket
    public void sendMessage(String message) throws Exception {
        if (session != null && session.isOpen()) {
            session.getBasicRemote().sendText(message);
            System.out.println("[" + clientId + "] Sent: " + message);
        } else {
            System.out.println("[" + clientId + "] Cannot send message — session closed");
        }
    }

    // Main method/Entry point
    public static void main(String[] args) throws Exception {
        int numClients = 10; // No. of simulated clients
        List<KubernetesWebSocketTest> clients = new ArrayList<>(); // Storing clients

        // Loop to create and connect multiple WebSocket clients
        for (int i = 0; i < numClients; i++) {
            KubernetesWebSocketTest client = new KubernetesWebSocketTest("Client-" + i); 
            WebSocketContainer container = ContainerProvider.getWebSocketContainer();
            // Connect client to WebSocket server
            container.connectToServer(client, new URI("ws://user-presence-service:8082/ws/presence"));
            clients.add(client); // store client for later use
        }

        // Wait for clients to connect
        Thread.sleep(2000);

        // Send initial messages from all clients multiple times to simulate load
        System.out.println("Sending initial messages");
        for (int i = 0; i < 5; i++) {
            for (KubernetesWebSocketTest client : clients) {
                client.sendMessage("Hello from " + client.clientId + " #" + i);
            }
            Thread.sleep(1000); // pause between rounds
        }

        // Simulate Gateway pod failure
        // (Kubernetes pod deletion must be done manually)
        System.out.println("Manually delete a Gateway pod now:");
        System.out.println("kubectl delete pod -l app=chat-gateway --force --grace-period=0");
        System.out.println("Waiting 15 seconds for manual pod deletion...");
        Thread.sleep(15000);
    
        // Send messages again to check if remaining Gateway replica handles them
        System.out.println("Sending messages after Gateway pod deletion");
        for (int i = 0; i < 5; i++) {
            for (KubernetesWebSocketTest client : clients) {
                client.sendMessage("After Gateway pod kill: " + client.clientId + " #" + i);
            }
            Thread.sleep(1000);
        }

        // Simulate Message Service pod failure  
        System.out.println("Now manually delete a Message Service pod:");
        System.out.println("kubectl delete pod -l app=message-service --force --grace-period=0");
        System.out.println("Waiting 15 seconds for manual pod deletion...");
        Thread.sleep(15000);

        // Send messages to ensure Message Service replica handles storage and delivery
        System.out.println("Sending messages after Message Service pod deletion");
        for (int i = 0; i < 5; i++) {
            for (KubernetesWebSocketTest client : clients) {
                client.sendMessage("After Message pod kill: " + client.clientId + " #" + i);
            }
            Thread.sleep(1000);
        }

        System.out.println("WebSocket Kubernetes test completed.");
    }
}
