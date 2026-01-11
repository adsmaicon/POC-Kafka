package com.example.demo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.apache.kafka.common.header.Header;
import java.nio.charset.StandardCharsets;

@Service
public class KafkaConsumer {
    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumer.class);


    @Autowired
    private StringRedisTemplate redisTemplate;

    @KafkaListener(
        topics = "${app.kafka.topic:test-topic}", 
        groupId = "poc-group",
        concurrency = "${spring.kafka.listener.concurrency:3}"
        )
    public void listen(ConsumerRecord<String, String> record) {
        String idempotencyKey = null;
        Header header = record.headers().lastHeader("idempotency-key");
        if (header != null) {
            idempotencyKey = new String(header.value(), StandardCharsets.UTF_8);
        }
        if (idempotencyKey == null) {
            logger.warn("Mensagem sem idempotency-key! value={}", record.value());
            return;
        }
        Boolean alreadyProcessed = redisTemplate.hasKey("kafka-idem:" + idempotencyKey);
        if (Boolean.TRUE.equals(alreadyProcessed)) {
            logger.warn("DUPLICIDADE Redis: Mensagem já processada! idempotency-key={} value={}", idempotencyKey, record.value());
            return;
        }
        // Marca como processada no Redis (TTL opcional, ex: 24h)
        redisTemplate.opsForValue().set("kafka-idem:" + idempotencyKey, "1");
        logger.info("Thread: {} | Mensagem recebida: {} | idempotency-key={}", Thread.currentThread().getName(), record.value(), idempotencyKey);
        // Aqui você pode adicionar a lógica de negócio idempotente

        try {
            Thread.sleep(200); // Simula processamento por 2 segundos
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.error("Thread interrompida durante o sleep", e);
        }
    }
}
