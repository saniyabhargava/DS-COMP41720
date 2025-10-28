package com.ucd.chat.message.model;

import java.time.Instant;

public class Message {
    private String messageId;
    private String chatId;
    private String senderId;
    private String recipientId;
    private String text;
    private String status; // SENT or STORED_FOR_LATER
    private Instant createdAt;

    public Message(String messageId, String chatId, String senderId, String recipientId, String text, String status, Instant createdAt) {
        this.messageId = messageId;
        this.chatId = chatId;
        this.senderId = senderId;
        this.recipientId = recipientId;
        this.text = text;
        this.status = status;
        this.createdAt = createdAt;
    }

    public String getMessageId() { return messageId; }
    public String getChatId() { return chatId; }
    public String getSenderId() { return senderId; }
    public String getRecipientId() { return recipientId; }
    public String getText() { return text; }
    public String getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
}
