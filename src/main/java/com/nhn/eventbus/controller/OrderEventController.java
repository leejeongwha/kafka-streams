package com.nhn.eventbus.controller;

import com.nhn.eventbus.event.OrderEvent;

import lombok.RequiredArgsConstructor;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/orders")
@RequiredArgsConstructor
public class OrderEventController {

	private static final String TOPIC = "order-events";

	private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

	@PostMapping
	public String publishOrderEvent(@RequestBody OrderEvent event) {
		kafkaTemplate.send(TOPIC, event.getOrderId(), event);
		return "주문 이벤트 발행 완료: " + event.getOrderId();
	}
}
