package com.ucd.chat.message.service;

import com.ucd.chat.message.model.Message;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

@Component
public class InMemoryQueue {
    private final Map<String, Queue<Message>> buckets = new ConcurrentHashMap<>();

    public void enqueue(Message m) {
        buckets.computeIfAbsent(m.getReceiver(), k -> new ConcurrentLinkedQueue<>()).add(m);
    }

    public List<Message> drain(String user) {
        Queue<Message> q = buckets.getOrDefault(user, new ConcurrentLinkedQueue<>());
        List<Message> out = new ArrayList<>();
        for (Message m; (m = q.poll()) != null; ) out.add(m);
        return out;
    }
}
