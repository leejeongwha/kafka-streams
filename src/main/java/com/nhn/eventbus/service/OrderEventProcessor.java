package com.nhn.eventbus.service;

import com.nhn.eventbus.event.OrderEvent;
import com.nhn.eventbus.event.ProcessedOrderEvent;

import lombok.extern.slf4j.Slf4j;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.support.serializer.JacksonJsonSerde;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Slf4j
@Configuration
@EnableKafkaStreams
public class OrderEventProcessor {

	private static final String INPUT_TOPIC = "order-events";
	private static final String OUTPUT_TOPIC = "processed-orders";
	private static final long MIN_AMOUNT = 10_000;

	@Bean
	public KStream<String, OrderEvent> orderStream(StreamsBuilder builder) {
		JacksonJsonSerde<OrderEvent> orderSerde = new JacksonJsonSerde<>(OrderEvent.class);
		JacksonJsonSerde<ProcessedOrderEvent> processedSerde = new JacksonJsonSerde<>(ProcessedOrderEvent.class);

		KStream<String, OrderEvent> stream = builder.stream(
				INPUT_TOPIC, Consumed.with(Serdes.String(), orderSerde));

		stream
				.peek((key, event) -> log.info("수신된 주문 이벤트: {}", event))
				.filter((key, event) -> {
					boolean eligible = "COMPLETED".equals(event.getStatus()) && event.getAmount() >= MIN_AMOUNT;
					if (!eligible) {
						log.info("필터링됨 - orderId: {}, status: {}, amount: {}",
								event.getOrderId(), event.getStatus(), event.getAmount());
					}
					return eligible;
				})
				.mapValues(this::transform)
				.peek((key, event) -> log.info("변환 완료 및 발행: {}", event))
				.to(OUTPUT_TOPIC, Produced.with(Serdes.String(), processedSerde));

		return stream;
	}

	private ProcessedOrderEvent transform(OrderEvent event) {
		String summary = "%s 상품 %d개, %,d원".formatted(
				event.getProductName(), event.getQuantity(), event.getAmount());

		return ProcessedOrderEvent.builder()
				.orderId(event.getOrderId())
				.userId(event.getUserId())
				.summary(summary)
				.amount(event.getAmount())
				.processedAt(LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME))
				.build();
	}
}
