package com.fraudguard;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.CrossOrigin;

@SpringBootApplication
@CrossOrigin(origins = "*")
public class FraudDetectionApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(FraudDetectionApiApplication.class, args);
    }
} 