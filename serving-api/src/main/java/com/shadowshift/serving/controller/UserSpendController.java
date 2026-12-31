package com.shadowshift.serving.controller;

import com.shadowshift.serving.model.ServingSummaryResponse;
import com.shadowshift.serving.model.UserSpendResponse;
import com.shadowshift.serving.repository.UserSpendRepository;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;

@RestController
public class UserSpendController {

    private final UserSpendRepository repository;

    public UserSpendController(UserSpendRepository repository) {
        this.repository = repository;
    }

    @GetMapping("/api/users/{id}/spend")
    public ResponseEntity<?> getUserSpend(@PathVariable("id") String userId) {
        return repository.findByUserId(userId)
                .<ResponseEntity<?>>map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.status(HttpStatus.NOT_FOUND)
                        .body(new ApiError(
                                HttpStatus.NOT_FOUND.value(),
                                "NOT_FOUND",
                                "No spend record found for userId=" + userId,
                                Instant.now()
                        )));
    }

    @GetMapping("/api/serving/summary")
    public ServingSummaryResponse getServingSummary() {
        return repository.getSummary();
    }

    public record ApiError(int status, String error, String message, Instant timestamp) {}
}