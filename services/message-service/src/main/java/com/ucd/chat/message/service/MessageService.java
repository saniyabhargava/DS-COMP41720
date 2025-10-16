package com.ucd.chat.message.service;

import com.ucd.chat.message.model.Message;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class MessageService {
  private final Map<String, List<Message>> store = new ConcurrentHashMap<>();
  private final AtomicLong seq = new AtomicLong(1000);

  public MessageService() {
    // seed hardcoded data for Week 5
    store.putIfAbsent("c1", new ArrayList<>(List.of(
      new Message("m-100", "c1", "u-alice", "hello 👋", Instant.now().minusSeconds(120)),
      new Message("m-101", "c1", "u-bob", "hey!", Instant.now().minusSeconds(60))
    )));
  }

  public List<Message> listByChat(String chatId) {
    return new ArrayList<>(store.getOrDefault(chatId, List.of()));
  }

  public Message add(Message in) {
    String id = "m-" + seq.incrementAndGet();
    Message saved = new Message(id, in.getChatId(), in.getSenderId(), in.getText(), Instant.now());
    store.computeIfAbsent(saved.getChatId(), k -> new ArrayList<>()).add(saved);
    return saved;
  }
}
