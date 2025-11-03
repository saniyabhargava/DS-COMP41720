package com.ucd.chat.userpresence.repository;

import com.ucd.chat.userpresence.model.User;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

// JPA repository
public interface UserRepository extends JpaRepository<User, Long> {
    Optional<User> findByUsername(String username);
}
