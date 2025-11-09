package com.ucd.chat.message.persistence;

import org.springframework.data.jpa.repository.*;
import org.springframework.data.repository.query.Param;
import java.util.List;

public interface MessageRepository extends JpaRepository<MessageEntity, Long> {

    @Query("SELECT m FROM MessageEntity m WHERE m.receiver = :user AND m.delivered = false ORDER BY m.createdAt ASC")
    List<MessageEntity> findPendingFor(@Param("user") String user);
}
