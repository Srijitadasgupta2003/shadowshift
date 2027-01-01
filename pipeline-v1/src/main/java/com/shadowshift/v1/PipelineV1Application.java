package com.shadowshift.v1;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class PipelineV1Application {

    public static void main(String[] args) {
        SpringApplication.run(PipelineV1Application.class, args);
    }
}