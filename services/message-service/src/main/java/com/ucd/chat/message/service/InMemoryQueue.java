package com.ucd.chat.message.service;

import com.ucd.chat.message.model.Message;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

@Component
public class InMemoryQueue {

    // Map to store messages for each user.
    // Key = receiver username (String), Value = a queue holding messages.
    private final Map<String, Queue<Message>> buckets = new ConcurrentHashMap<>();

    // Method used to add a message to the correct user's queue.
    public void enqueue(Message m) {
        // If the receiver has no queue yet, create one.
        // Then add the message to that queue.
        buckets.computeIfAbsent(m.getReceiver(), k -> new ConcurrentLinkedQueue<>()).add(m);
    }

    // Method used when a user comes online to get all queued messages.
    public List<Message> drain(String user) {
        // Get the queue for that user. If none exists, use an empty queue.
        Queue<Message> q = buckets.getOrDefault(user, new ConcurrentLinkedQueue<>());

        // Store drained messages in a list before returning.
        List<Message> out = new ArrayList<>();

        // Poll removes messages one by one until queue is empty.
        for (Message m; (m = q.poll()) != null; ) out.add(m);

        return out;
    }
}
