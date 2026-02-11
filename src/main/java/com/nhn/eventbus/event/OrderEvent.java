package com.nhn.eventbus.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

	private String orderId;
	private String userId;
	private String productName;
	private int quantity;
	private long amount;
	private String status; // CREATED, COMPLETED, CANCELLED
}
