package com.cs2predictor.gsibridge.config;

public record KafkaProducerConfig(
        String bootstrapServers,
        String topic,
        String acks,
        int lingerMs,
        String compressionType
) {}
