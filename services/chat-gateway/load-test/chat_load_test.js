// chat_load_test_fixed.js
import axios from "axios";
import { Client } from "@stomp/stompjs";
import SockJS from "sockjs-client";

const REST_URL = "http://localhost:32075/api/gateway";
const WS_URL = "http://localhost:32075/ws"; // SockJS uses HTTP endpoint
const PASSWORD = "pass123";
const NUM_USERS = 300;

const users = [];

// ----------------------
// Register & login
// ----------------------
async function registerUser(username) {
  try {
    const res = await axios.post(`${REST_URL}/register`, { username, password: PASSWORD });
    const userId = res.data.userId || res.data.id;
    console.log(`[REGISTER] ${username} created with id=${userId}`);
    users.push({ username, userId, password: PASSWORD });
  } catch (err) {
    if (err.response?.data?.error?.toLowerCase()?.includes("already exists")) {
      console.log(`[REGISTER] ${username} already exists`);
      const userRes = await axios.get(`${REST_URL}/username/${username}`);
      const userId = userRes.data.userId || userRes.data.id;
      users.push({ username, userId, password: PASSWORD });
    } else {
      console.error(`[REGISTER] ${username} failed: ${err.message}`);
    }
  }
}

async function loginUser(user) {
  try {
    const res = await axios.post(`${REST_URL}/login`, { username: user.username, password: user.password });
    user.loggedIn = true;
    if (!user.userId) user.userId = res.data.userId || res.data.id;
    console.log(`[LOGIN] ${user.username} success (id=${user.userId})`);
    return true;
  } catch (err) {
    console.log(`[LOGIN] ${user.username} failed: ${err.response?.data?.error || err.message}`);
    user.loggedIn = false;
    return false;
  }
}

async function logoutUser(user) {
  if (!user.userId || !user.loggedIn) return;
  try {
    await axios.post(`${REST_URL}/logout/${user.userId}`);
    console.log(`[LOGOUT] ${user.username}`);
    user.loggedIn = false;
  } catch (err) {
    console.log(`[LOGOUT] ${user.username} failed: ${err.message}`);
  }
}

// ----------------------
// Connect to WS & send message
// ----------------------
function connectWS(user, recipientId) {
  const client = new Client({
    webSocketFactory: () => new SockJS(WS_URL),
    reconnectDelay: 5000,
    debug: (msg) => console.log(`[WS ${user.username}] ${msg}`),
  });

  client.onConnect = () => {
    console.log(`[WS ${user.username}] connected`);

    // Subscribe to own queue
    client.subscribe(`/queue/messages-${user.userId}`, (msg) => {
      console.log(`[WS ${user.username}] received: ${msg.body}`);
    });

    // Send message to recipient
    client.publish({
      destination: "/app/sendMessage",
      body: JSON.stringify({
        sender: user.userId,
        receiver: recipientId,
        content: `Hello from ${user.username}`,
      }),
    });
  };

  client.onStompError = (frame) => console.error(`[WS ${user.username}] STOMP error: ${frame.body}`);
  client.onWebSocketError = (evt) => console.error(`[WS ${user.username}] WS error:`, evt);

  client.activate();
  return client;
}

// ----------------------
// Main Load Test
// ----------------------
(async () => {
  // 1️⃣ Register users
  for (let i = 1; i <= NUM_USERS; i++) {
    await registerUser(`testuser${i}`);
  }

  // 2️⃣ Login users
  for (const user of users) await loginUser(user);

  // 3️⃣ Connect WS & send messages
  const wsClients = [];
  for (let i = 0; i < users.length; i++) {
    const sender = users[i];
    const receiver = users[(i + 1) % users.length]; // next user
    if (sender.loggedIn && sender.userId && receiver.userId) {
      wsClients.push(connectWS(sender, receiver.userId));
    }
  }

  // Wait for messages
  await new Promise((r) => setTimeout(r, 5000));

  // 4️⃣ Logout
  for (const user of users) await logoutUser(user);

  // Disconnect WS
  wsClients.forEach((client) => client.deactivate());

  console.log("Load test completed.");
})();
