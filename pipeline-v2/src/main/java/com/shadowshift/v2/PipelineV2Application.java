package com.shadowshift.v2;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class PipelineV2Application {

    public static void main(String[] args) {
        SpringApplication.run(PipelineV2Application.class, args);
    }
}