# EventBus Processor

Kafka Streams 기반 주문 이벤트 필터링 및 변환 처리기

## 기술 스택

- Spring Boot 4.0.2
- Kafka Streams (Spring Kafka 4.0)
- Java 21

## 변경 내용 요약

| 이전 (Consumer/Producer) | 이후 (Kafka Streams) |
|---|---|
| `@KafkaListener` + `KafkaTemplate` | `StreamsBuilder` + `KStream` DSL |
| `@Service` | `@Configuration` + `@EnableKafkaStreams` |
| 수동 if 분기로 필터링 | `.filter()` 선언적 파이프라인 |
| `kafkaTemplate.send()` | `.to()` 스트림 출력 |
| `JsonSerde` (deprecated) | `JacksonJsonSerde` (Spring Kafka 4.0) |

## 스트림 파이프라인

```
order-events → peek(로깅) → filter(COMPLETED + 10,000원 이상) → mapValues(변환) → peek(로깅) → processed-orders
```

## 테스트

```bash
# 통과 케이스 (COMPLETED + 금액 10,000 이상)
curl -X POST http://localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"orderId":"ORD-001","userId":"user-1","productName":"노트북","quantity":1,"amount":1500000,"status":"COMPLETED"}'

# 필터링 케이스 (금액 부족)
curl -X POST http://localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"orderId":"ORD-002","userId":"user-2","productName":"볼펜","quantity":3,"amount":3000,"status":"COMPLETED"}'

# 필터링 케이스 (CANCELLED 상태)
curl -X POST http://localhost:8080/orders -H 'Content-Type: application/json' \
  -d '{"orderId":"ORD-003","userId":"user-3","productName":"모니터","quantity":2,"amount":800000,"status":"CANCELLED"}'
```