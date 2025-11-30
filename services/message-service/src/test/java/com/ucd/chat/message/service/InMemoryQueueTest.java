package com.ucd.chat.message.service;

import com.ucd.chat.message.model.Message;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class InMemoryQueueTest {

    @Test
    void enqueue_andDrain_arePerUser() {
        InMemoryQueue queue = new InMemoryQueue();

        Message m1 = new Message("alice", "bob", "1");
        Message m2 = new Message("alice", "bob", "2");
        Message m3 = new Message("carol", "dave", "x");

        queue.enqueue(m1);
        queue.enqueue(m2);
        queue.enqueue(m3);

        List<Message> bobMessages = queue.drain("bob");
        List<Message> bobSecondDrain = queue.drain("bob");
        List<Message> daveMessages = queue.drain("dave");

        assertThat(bobMessages).extracting(Message::getContent)
                               .containsExactly("1", "2");
        assertThat(bobSecondDrain).isEmpty();
        assertThat(daveMessages).extracting(Message::getContent)
                                .containsExactly("x");
    }
}
