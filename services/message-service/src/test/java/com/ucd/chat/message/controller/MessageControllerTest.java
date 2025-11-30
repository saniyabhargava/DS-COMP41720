package com.ucd.chat.message.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.persistence.MessageEntity;
import com.ucd.chat.message.service.MessageService;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;
import java.util.List;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.eq;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(MessageController.class)
@ActiveProfiles("test")
class MessageControllerTest {

    @Autowired
    private MockMvc mvc;

    @Autowired
    private ObjectMapper mapper;

    @MockBean
    private MessageService service;

    private MessageEntity entity(String sender, String receiver,
                                 String content, boolean delivered, boolean read) {
        MessageEntity e = new MessageEntity(sender, receiver, content);
        e.setDelivered(delivered);
        e.setRead(read);
        e.setCreatedAt(Instant.now());
        return e;
    }

    @Test
    void createMessage_returnsOkAndBody() throws Exception {
        Message body = new Message("alice", "bob", "hello");
        MessageEntity saved = entity("alice", "bob", "hello", true, false);

        // Making use of Mockito.any(...) explicitly to avoid clash with Hamcrest any()
        Mockito.when(service.createMessage(Mockito.any(Message.class), eq(true)))
               .thenReturn(saved);

        mvc.perform(post("/api/message/messages")
                .param("delivered", "true")
                .contentType(MediaType.APPLICATION_JSON)
                .content(mapper.writeValueAsString(body)))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.sender", is("alice")))
           .andExpect(jsonPath("$.receiver", is("bob")))
           .andExpect(jsonPath("$.delivered", is(true)));
    }

    @Test
    void getPending_returnsListOfEntities() throws Exception {
        Mockito.when(service.getPending("bob"))
               .thenReturn(List.of(entity("a","bob","x", false, false)));

        mvc.perform(get("/api/message/pending")
                .param("user", "bob"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$", hasSize(1)))
           .andExpect(jsonPath("$[0].receiver", is("bob")))
           .andExpect(jsonPath("$[0].delivered", is(false)));
    }

    @Test
    void deliverPending_returnsDeliveredCount() throws Exception {
        Mockito.when(service.deliverPending("bob")).thenReturn(3);

        mvc.perform(post("/api/message/deliverPending")
                .param("user", "bob"))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.deliveredCount", is(3)));
    }

    @Test
    void markRead_returnsUpdatedEntity() throws Exception {
        Mockito.when(service.markRead(5L))
               .thenReturn(entity("a","b","c", true, true));

        mvc.perform(post("/api/message/messages/{id}/read", 5L))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.read", is(true)));
    }

    @Test
    void getOne_returnsEntity() throws Exception {
        Mockito.when(service.getById(10L))
               .thenReturn(entity("a","b","c", true, false));

        mvc.perform(get("/api/message/messages/{id}", 10L))
           .andExpect(status().isOk())
           .andExpect(jsonPath("$.sender", is("a")))
           .andExpect(jsonPath("$.receiver", is("b")));
    }
}
