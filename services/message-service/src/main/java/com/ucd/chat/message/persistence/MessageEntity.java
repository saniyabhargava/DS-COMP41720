package com.ucd.chat.message.persistence;

import jakarta.persistence.*;
import java.time.Instant;

/**
 * Simple JPA entity for a chat message.
 *
 * Delivery states we track:
 *  - delivered = false  -> queued/pending in DB
 *  - delivered = true   -> we (Message Service) already sent it out (e.g., to Gateway)
 *
 * Read states we track:
 *  - read = false -> receiver hasn't opened/seen it
 *  - read = true  -> receiver opened the chat; we time-stamp that moment in readAt
 */
@Entity
@Table(
    name = "messages",
    indexes = {
        @Index(name = "idx_messages_receiver_delivered", columnList = "receiver,delivered"),
        @Index(name = "idx_messages_receiver_read", columnList = "receiver,read")
    }
)
public class MessageEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false) private String sender;
    @Column(nullable = false) private String receiver;

    @Column(nullable = false, length = 4000) private String content;

    @Column(nullable = false)
    private Instant createdAt;

    /** false = queued (not yet delivered), true = already delivered to Gateway/client */
    @Column(nullable = false)
    private boolean delivered = false;

    /** false = unread, true = receiver has read/seen it */
    @Column(nullable = false)
    private boolean read = false;

    /** timestamp when receiver actually read it */
    private Instant readAt;

    public MessageEntity() {}

    public MessageEntity(String sender, String receiver, String content) {
        this.sender = sender;
        this.receiver = receiver;
        this.content = content;
    }

    /** auto-fill createdAt server-side to avoid client tampering */
    @PrePersist
    public void onCreate() {
        if (createdAt == null) {
            createdAt = Instant.now();
        }
    }

    // --- getters/setters ---

    public Long getId() { return id; }

    public String getSender() { return sender; }
    public void setSender(String sender) { this.sender = sender; }

    public String getReceiver() { return receiver; }
    public void setReceiver(String receiver) { this.receiver = receiver; }

    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }

    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }

    public boolean isDelivered() { return delivered; }
    public void setDelivered(boolean delivered) { this.delivered = delivered; }

    public boolean isRead() { return read; }
    public void setRead(boolean read) { this.read = read; }

    public Instant getReadAt() { return readAt; }
    public void setReadAt(Instant readAt) { this.readAt = readAt; }
}
