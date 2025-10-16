package com.ucd.chat.message.controller;

import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.service.MessageService;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/messages")
public class MessageController {

  private final MessageService svc = new MessageService(); // simple in-memory for Week 5

  @GetMapping
  public List<Message> list(@RequestParam String chatId) {
    return svc.listByChat(chatId);
  }

  @PostMapping
  public Message create(@RequestBody Message payload) {
    return svc.add(payload);
  }
}
