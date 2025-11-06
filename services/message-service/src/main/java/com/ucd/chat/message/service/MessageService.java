package com.ucd.chat.message.service;

import java.util.List;
import java.util.Map;

 import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.ucd.chat.message.model.Message;

@Service
public class MessageService {
    private static final Logger log = LoggerFactory.getLogger(MessageService.class);
    private final InMemoryQueue queue;

    public MessageService(InMemoryQueue queue) { this.queue = queue; }

    public void accept(Message m) {
        if ("STORED_FOR_LATER".equals(m.getStatus())) {
            queue.enqueue(m);
            log.info("Queued offline message sender={} -> receiver={} content={}", m.getSender(), m.getReceiver(), m.getContent());
        } else {
            log.info("Delivered online message sender={} -> receiver={} content={}", m.getSender(), m.getReceiver(), m.getContent());
        }
    }

    public List<Message> drainFor(String user) {
        List<Message> list = queue.drain(user);
        log.info("Drained {} pending for {}", list.size(), user);
        return list;
    }

    // tolerant mapping for whatever the gateway sends
    public static Message fromFlexibleBody(Map<String, Object> body) {
        String sender   = first(body, "sender","from","senderId","fromId","source");
        String receiver = first(body, "receiver","to","receiverId","toId","target");
        String content  = first(body, "content","message","text","body");
        String status   = first(body, "status");
        return new Message(sender, receiver, content, status);
    }
    private static String first(Map<String,Object> b, String... keys) {
        for (String k : keys) {
            Object v = b.get(k);
            if (v != null) {
                String s = String.valueOf(v).trim();
                if (!s.isEmpty()) return s;
            }
        }
        return null;
    }
}
