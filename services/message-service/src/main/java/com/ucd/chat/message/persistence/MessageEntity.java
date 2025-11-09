package com.ucd.chat.message.persistence;

import jakarta.persistence.*;
import java.time.Instant;

@Entity
@Table(name = "messages", indexes = {
    @Index(name = "idx_messages_receiver_delivered", columnList = "receiver,delivered")
})
public class MessageEntity {

    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false) private String sender;
    @Column(nullable = false) private String receiver;
    @Column(nullable = false, length = 4000) private String content;

    @Column(nullable = false) private Instant createdAt = Instant.now();

    /** false = pending; true = delivered (drained to gateway) */
    @Column(nullable = false) private boolean delivered = false;

    public MessageEntity() {}
    public MessageEntity(String sender, String receiver, String content) {
        this.sender = sender; this.receiver = receiver; this.content = content;
    }

    // getters/setters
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
}
