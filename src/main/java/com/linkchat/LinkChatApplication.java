package com.linkchat;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class LinkChatApplication {

    public static void main(String[] args) {
        SpringApplication.run(LinkChatApplication.class, args);
    }
}
