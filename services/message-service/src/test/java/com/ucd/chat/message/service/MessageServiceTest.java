package com.ucd.chat.message.service;

import com.ucd.chat.message.model.Message;
import com.ucd.chat.message.persistence.MessageEntity;
import com.ucd.chat.message.persistence.MessageRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class MessageServiceTest {

    @Mock
    private MessageRepository repo;

    @InjectMocks
    private MessageService service;

    private Message dto(String sender, String receiver, String content) {
        Message m = new Message();
        m.setSender(sender);
        m.setReceiver(receiver);
        m.setContent(content);
        return m;
    }

    private MessageEntity entity(String sender, String receiver,
                                 String content, boolean delivered, boolean read) {
        MessageEntity e = new MessageEntity(sender, receiver, content);
        e.setDelivered(delivered);
        e.setRead(read);
        e.setCreatedAt(Instant.now());
        return e;
    }

    @Test
    void createMessage_setsDeliveredFlag_andDefaultsUnread() {
        when(repo.save(any(MessageEntity.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        Message body = dto("alice", "bob", "hello");
        MessageEntity saved = service.createMessage(body, true);

        assertThat(saved.getSender()).isEqualTo("alice");
        assertThat(saved.getReceiver()).isEqualTo("bob");
        assertThat(saved.getContent()).isEqualTo("hello");
        assertThat(saved.isDelivered()).isTrue();
        assertThat(saved.isRead()).isFalse();
        assertThat(saved.getCreatedAt()).isNotNull();
    }

    @Test
    void getPending_delegatesToRepository() {
        List<MessageEntity> pending = List.of(entity("a","bob","x", false, false));
        when(repo.findPendingFor("bob")).thenReturn(pending);

        List<MessageEntity> result = service.getPending("bob");

        assertThat(result).isSameAs(pending);
    }

    @Test
    void deliverPending_marksPendingAsDelivered_andSavesAll() {
        MessageEntity m1 = entity("a","bob","1", false, false);
        MessageEntity m2 = entity("a","bob","2", false, false);
        when(repo.findPendingFor("bob")).thenReturn(List.of(m1, m2));

        int count = service.deliverPending("bob");

        assertThat(count).isEqualTo(2);
        assertThat(m1.isDelivered()).isTrue();
        assertThat(m2.isDelivered()).isTrue();
        verify(repo).saveAll(List.of(m1, m2));
    }

    @Test
    void markRead_setsReadAndTimestamp_onlyIfNotAlreadyRead() {
        MessageEntity e = entity("a","b","c", true, false);
        when(repo.findById(5L)).thenReturn(Optional.of(e));
        when(repo.save(any(MessageEntity.class))).thenAnswer(inv -> inv.getArgument(0));

        MessageEntity result = service.markRead(5L);

        assertThat(result.isRead()).isTrue();
        assertThat(result.getReadAt()).isNotNull();
    }

    @Test
    void markRead_throwsWhenIdNotFound() {
        when(repo.findById(99L)).thenReturn(Optional.empty());

        assertThrows(IllegalArgumentException.class,
                () -> service.markRead(99L));
    }

    @Test
    void getById_returnsEntity() {
        MessageEntity e = entity("a","b","c", true, false);
        when(repo.findById(10L)).thenReturn(Optional.of(e));

        MessageEntity result = service.getById(10L);

        assertThat(result).isSameAs(e);
    }

    @Test
    void getById_throwsWhenMissing() {
        when(repo.findById(123L)).thenReturn(Optional.empty());

        assertThrows(IllegalArgumentException.class,
                () -> service.getById(123L));
    }
}
