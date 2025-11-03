package com.ucd.chat.message.service;

import com.ucd.chat.message.model.Message;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class MessageService {
    private final Map<String, List<Message>> store = new ConcurrentHashMap<>();
    private final AtomicLong seq = new AtomicLong(1000);

<<<<<<< Updated upstream
    public Message save(String chatId, String senderId, String recipientId, String text, String status) {
        String id = "m-" + seq.incrementAndGet();
        Message msg = new Message(id, chatId, senderId, recipientId, text, status, Instant.now());
        store.computeIfAbsent(chatId, k -> new ArrayList<>()).add(msg);
        return msg;
    }
=======
  public MessageService() {
    store.putIfAbsent("c1", new ArrayList<>(List.of(
      new Message("m-100", "c1", "u-alice", "hello 👋", Instant.now().minusSeconds(120)),
      new Message("m-101", "c1", "u-bob", "hey!", Instant.now().minusSeconds(60))
    )));
  }
>>>>>>> Stashed changes

    public List<Message> history(String chatId) {
        return new ArrayList<>(store.getOrDefault(chatId, List.of()));
    }

    public Map<String, List<Message>> all() {
        return store;
    }
}
