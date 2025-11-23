package com.ucd.chat.userpresence;

import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
@EnableScheduling
public class UserPresenceApplication {
    public static void main(String[] args) {
        SpringApplication.run(UserPresenceApplication.class, args);
    }
}
