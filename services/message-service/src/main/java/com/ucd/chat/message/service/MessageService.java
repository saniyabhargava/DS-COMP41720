package com.ucd.chat.message.service;

import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.persistence.MessageEntity;
import com.ucd.chat.message.persistence.MessageRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Thin service that coordinates DB work for messages.
 * Keeps all write operations in @Transactional boundaries.
 */
@Service
public class MessageService {

    private final MessageRepository repo;

    public MessageService(MessageRepository repo) {
        this.repo = repo;
    }

    /**
     * Create and persist a message row.
     * delivered = true  -> real-time delivery already happened (just logging)
     * delivered = false -> queued for later (recipient offline)
     */
    @Transactional
    public MessageEntity createMessage(Message body, boolean delivered) {
        MessageEntity e = new MessageEntity(body.getSender(), body.getReceiver(), body.getContent());
        e.setDelivered(delivered);
        // New messages always start unread; readAt remains null.
        e.setRead(false);
        // createdAt is set in entity default; keep explicit safety:
        if (e.getCreatedAt() == null) {
            e.setCreatedAt(Instant.now());
        }
        return repo.save(e);
    }

    /**
     * Return all undelivered messages for a user, oldest first.
     */
    @Transactional(readOnly = true)
    public List<MessageEntity> getPending(String user) {
        return repo.findPendingFor(user);
    }

    /**
     * Flip all pending for a user to delivered=true.
     * Returns number of rows updated.
     */
    @Transactional
    public int deliverPending(String user) {
        List<MessageEntity> pending = repo.findPendingFor(user);
        for (MessageEntity m : pending) {
            m.setDelivered(true);
        }
        repo.saveAll(pending);
        return pending.size();
    }

    /**
     * Mark a single message as read now.
     * If it is already read, we just return it.
     */
    @Transactional
    public MessageEntity markRead(Long id) {
        MessageEntity e = repo.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("message id not found: " + id));
        if (!e.isRead()) {
            e.setRead(true);
            e.setReadAt(Instant.now());
            repo.save(e);
        }
        return e;
    }

    /**
     * This is for testing, I fetch one ID here.
     */
    @Transactional(readOnly = true)
    public MessageEntity getById(Long id) {
        return repo.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("message id not found: " + id));
    }
}
