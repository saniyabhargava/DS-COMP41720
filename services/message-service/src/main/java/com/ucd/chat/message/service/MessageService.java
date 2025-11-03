package com.ucd.chat.message.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.stereotype.Service;

import com.ucd.chat.message.model.Message;

@Service
public class MessageService {
    private final Map<String, List<Message>> store = new ConcurrentHashMap<>();
    private final AtomicLong seq = new AtomicLong(1000);

    public Message save(String chatId, String senderId, String recipientId, String text, String status) {
        String id = "m-" + seq.incrementAndGet();
        Message msg = new Message(id, chatId, senderId, recipientId, text, status, Instant.now());
        store.computeIfAbsent(chatId, k -> new ArrayList<>()).add(msg);
        return msg;
    }

    public List<Message> history(String chatId) {
        return new ArrayList<>(store.getOrDefault(chatId, List.of()));
    }

    public Map<String, List<Message>> all() {
        return store;
    }

    public void pushPending(String userId, Object object) {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'pushPending'");
    }
}
