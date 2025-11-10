package com.ucd.chat.message.service;

import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.persistence.MessageEntity;
import com.ucd.chat.message.persistence.MessageRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Very small service layer.
 * - Validates incoming Message DTO
 * - Calls the JPA repository
 * - Encodes the "delivered/read" business flags
 */
@Service
public class MessageService {

    private static final Logger log = LoggerFactory.getLogger(MessageService.class);

    private final MessageRepository repo;

    public MessageService(MessageRepository repo) {
        this.repo = repo;
    }

    /** List undelivered messages for a user (ordered by createdAt ASC). */
    public List<MessageEntity> getPending(String user) {
        String u = safeTrim(user);
        if (u.isEmpty()) {
            throw new IllegalArgumentException("Query param 'user' must not be blank");
        }
        return repo.findPendingFor(u);
    }

    /** Create and persist a message. delivered flag controls initial state. */
    public MessageEntity createMessage(Message body, boolean delivered) {
        validateMessageDto(body);

        MessageEntity e = new MessageEntity(
                body.getSender().trim(),
                body.getReceiver().trim(),
                body.getContent()
        );
        e.setDelivered(delivered); // false = queued, true = already delivered

        MessageEntity saved = repo.save(e);
        log.info("Saved message id={} sender={} -> receiver={} delivered={}",
                saved.getId(), saved.getSender(), saved.getReceiver(), saved.isDelivered());
        return saved;
    }

    /**
     * Flip delivered=true for all pending messages for the given user.
     * Returns how many were updated.
     */
    @Transactional
    public int deliverPending(String user) {
        String u = safeTrim(user);
        if (u.isEmpty()) {
            throw new IllegalArgumentException("Query param 'user' must not be blank");
        }
        List<MessageEntity> pending = repo.findPendingFor(u);
        pending.forEach(m -> m.setDelivered(true));
        repo.saveAll(pending);
        log.info("Marked {} messages delivered for user={}", pending.size(), u);
        return pending.size();
    }

    /** Mark a single message as read now. */
    @Transactional
    public MessageEntity markRead(Long id) {
        MessageEntity m = repo.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("Message id not found: " + id));
        if (!m.isRead()) {
            m.setRead(true);
            m.setReadAt(Instant.now());
            repo.save(m);
            log.info("Marked message id={} as read", id);
        }
        return m;
    }

    /** Convenience for tests/inspection. */
    public MessageEntity getById(Long id) {
        return repo.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("Message id not found: " + id));
    }

    // ---------- helpers ----------

    private void validateMessageDto(Message body) {
        if (body == null) throw new IllegalArgumentException("Body must not be null");
        if (isBlank(body.getSender())) throw new IllegalArgumentException("sender is required");
        if (isBlank(body.getReceiver())) throw new IllegalArgumentException("receiver is required");
        if (isBlank(body.getContent())) throw new IllegalArgumentException("content is required");
    }

    private static boolean isBlank(String s) {
        return s == null || s.trim().isEmpty();
    }

    private static String safeTrim(String s) {
        return s == null ? "" : s.trim();
    }
}
