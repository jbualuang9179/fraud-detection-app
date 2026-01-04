package com.jirapong.fraud_detection_app.events;

public record Transaction(String transactionId,
                          String userId,
                          double amount,
                          String timestamp) {
}
