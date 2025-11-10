package com.ucd.chat.message.persistence;

import org.springframework.data.jpa.repository.*;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

/**
 * Simple JPA repository with a few targeted queries.
 * We use JPQL (entity field names) instead of raw SQL for portability.
 */
public interface MessageRepository extends JpaRepository<MessageEntity, Long> {

    /** All not-yet-delivered messages for a user. */
    @Query("""
           SELECT m FROM MessageEntity m
            WHERE m.receiver = :user AND m.delivered = false
            ORDER BY m.createdAt ASC
           """)
    List<MessageEntity> findPendingFor(@Param("user") String user);

    /** All unread messages. */
    @Query("""
           SELECT m FROM MessageEntity m
            WHERE m.receiver = :user AND m.read = false
            ORDER BY m.createdAt ASC
           """)
    List<MessageEntity> findUnreadFor(@Param("user") String user);

    /** Mark every undelivered message as delivered for a user */
    @Modifying
    @Query("""
           UPDATE MessageEntity m
              SET m.delivered = true
            WHERE m.receiver = :user AND m.delivered = false
           """)
    int markAllDelivered(@Param("user") String user);

    /** Mark every unread message as read for a user. */
    @Modifying
    @Query("""
           UPDATE MessageEntity m
              SET m.read = true,
                  m.readAt = :now
            WHERE m.receiver = :user AND m.read = false
           """)
    int markAllRead(@Param("user") String user, @Param("now") Instant now);
}
