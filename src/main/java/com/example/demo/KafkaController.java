package com.example.demo;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/kafka")
public class KafkaController {
    @Autowired
    private KafkaProducer producer;


    @PostMapping("/publish")
    public ResponseEntity<String> sendMessage(@RequestBody MessageRequest request) {
        producer.sendMessage(request.getMessage());
        return ResponseEntity.ok("Mensagem enviada: " + request.getMessage());
    }

    @PostMapping("/publish-massive")
    public ResponseEntity<String> sendMassiveMessages(@RequestParam(defaultValue = "10000") int quantidade) {
        // Envia as mensagens em paralelo
        java.util.stream.IntStream.range(0, quantidade).parallel().forEach(i -> {
            producer.sendMessage("msg-" + i + "-" + java.util.UUID.randomUUID());
        });
        return ResponseEntity.ok(quantidade + " mensagens enviadas para o Kafka.");
    }
}

class MessageRequest {
    private String message;
    public String getMessage() { return message; }
    public void setMessage(String message) { this.message = message; }
}
