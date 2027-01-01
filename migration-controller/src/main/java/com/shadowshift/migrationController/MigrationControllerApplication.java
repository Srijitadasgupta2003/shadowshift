package com.shadowshift.migrationController;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class MigrationControllerApplication {

    public static void main(String[] args) {
        SpringApplication.run(MigrationControllerApplication.class, args);
    }
}
