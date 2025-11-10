package com.ucd.chat.message.model;

import java.time.Instant;

/**
 * Tiny DTO used on the wire (REST body). We keep it minimal.
 * We do NOT accept delivered/read flags from clients
 */
public class Message {
    private String sender;
    private String receiver;
    private String content;
    private Instant createdAt = Instant.now();

    public Message() {}

    public Message(String sender, String receiver, String content) {
        this.sender = sender;
        this.receiver = receiver;
        this.content = content;
    }

    public String getSender() { return sender; }
    public void setSender(String sender) { this.sender = sender; }

    public String getReceiver() { return receiver; }
    public void setReceiver(String receiver) { this.receiver = receiver; }

    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }

    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
}
