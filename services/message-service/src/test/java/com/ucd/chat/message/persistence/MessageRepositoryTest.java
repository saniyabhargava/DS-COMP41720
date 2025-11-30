package com.ucd.chat.message.persistence;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.test.context.ActiveProfiles;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DataJpaTest
@ActiveProfiles("test")
class MessageRepositoryTest {

    @Autowired
    private MessageRepository repo;

    private MessageEntity message(String sender, String receiver, String content,
                                  boolean delivered, boolean read) {
        MessageEntity m = new MessageEntity(sender, receiver, content);
        m.setDelivered(delivered);
        m.setRead(read);
        m.setCreatedAt(Instant.now());
        return m;
    }

    @Test
    void save_persistsDefaultFields() {
        MessageEntity saved = repo.save(message("alice", "bob", "hi", false, false));

        assertThat(saved.getId()).isNotNull();
        assertThat(saved.getSender()).isEqualTo("alice");
        assertThat(saved.getReceiver()).isEqualTo("bob");
        assertThat(saved.getContent()).isEqualTo("hi");
        assertThat(saved.isDelivered()).isFalse();
        assertThat(saved.isRead()).isFalse();
        assertThat(saved.getCreatedAt()).isNotNull();
        assertThat(saved.getReadAt()).isNull();
    }

    @Test
    void findPendingFor_returnsOnlyUndelivered_forReceiver_sortedByCreatedAt() throws Exception {
        MessageEntity m1 = message("a", "bob", "1", false, false);
        Thread.sleep(3);
        MessageEntity m2 = message("a", "bob", "2", false, false);
        MessageEntity delivered = message("a", "bob", "3", true, false);
        MessageEntity otherUser = message("a", "carol", "x", false, false);

        repo.saveAll(List.of(m1, m2, delivered, otherUser));

        List<MessageEntity> pending = repo.findPendingFor("bob");

        assertThat(pending).hasSize(2);
        assertThat(pending).extracting(MessageEntity::getContent)
                           .containsExactly("1", "2");
    }

    @Test
    void markAllDelivered_updatesOnlyUndeliveredRows() {
        repo.save(message("a", "bob", "1", false, false));
        repo.save(message("a", "bob", "2", false, false));
        repo.save(message("a", "bob", "3", true, false)); // already delivered

        int updated = repo.markAllDelivered("bob");

        assertThat(updated).isEqualTo(2);
        List<MessageEntity> pending = repo.findPendingFor("bob");
        assertThat(pending).isEmpty();
    }

    @Test
    void markAllRead_setsReadAndReadAt() {
        MessageEntity unread1 = message("a", "bob", "1", true, false);
        MessageEntity unread2 = message("a", "bob", "2", true, false);
        MessageEntity alreadyRead = message("a", "bob", "3", true, true);
        repo.saveAll(List.of(unread1, unread2, alreadyRead));

        Instant now = Instant.now();
        int updated = repo.markAllRead("bob", now);

        assertThat(updated).isEqualTo(2);

        List<MessageEntity> unreadRemaining = repo.findUnreadFor("bob");
        assertThat(unreadRemaining).isEmpty();
    }
}
