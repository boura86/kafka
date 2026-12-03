package org.example.streams.kafkaconnect;

public record PGUser(
    Integer id,
    String name,
    String email
) {}