# POC Kafka Concorrência - Spring Boot

Este projeto é uma Prova de Conceito (POC) para testar concorrência usando Apache Kafka com Spring Boot.

## Funcionalidades
- Produtor Kafka via endpoint REST
- Consumidor Kafka concorrente configurável
- Ajuste fácil do nível de concorrência
- Monitoramento simples via logs

## Como executar

1. **Pré-requisitos:**
   - Java 17+
   - Maven
   - Kafka em execução local (`localhost:9092`)

2. **Build:**
   ```sh
   ./mvnw clean package
   ```

3. **Executar:**
   ```sh
   ./mvnw spring-boot:run
   ```

4. **Testar envio de mensagem:**
   ```sh
   curl -X POST http://localhost:8080/api/kafka/publish -H 'Content-Type: application/json' -d '{"message": "teste"}'
   ```

## Configuração de concorrência

Edite o arquivo `src/main/resources/application.properties` para ajustar o número de threads do consumidor Kafka:

```
spring.kafka.listener.concurrency=3
```

## Estrutura básica
- `PocKafkaApplication.java`: inicialização Spring Boot
- Controller REST: para enviar mensagens
- Producer: envia mensagens para o Kafka
- Consumer: consome mensagens com concorrência configurável

---

> **Observação:**
> Certifique-se de que o Kafka está rodando localmente antes de iniciar a aplicação.
