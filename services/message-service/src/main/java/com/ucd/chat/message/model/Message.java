package com.ucd.chat.message.model;

import java.time.Instant;

public class Message {
    private String sender;
    private String receiver;
    private String content;
    private Instant createdAt = Instant.now();
    private String status; 

    public Message() {}
    public Message(String sender, String receiver, String content, String status) {
        this.sender = sender; this.receiver = receiver; this.content = content; this.status = status;
    }

    public String getSender() { return sender; }
    public void setSender(String sender) { this.sender = sender; }
    public String getReceiver() { return receiver; }
    public void setReceiver(String receiver) { this.receiver = receiver; }
    public String getContent() { return content; }
    public void setContent(String content) { this.content = content; }
    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
}
