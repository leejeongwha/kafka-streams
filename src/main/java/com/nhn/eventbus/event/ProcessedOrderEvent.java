package com.nhn.eventbus.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ProcessedOrderEvent {

	private String orderId;
	private String userId;
	private String summary;
	private long amount;
	private String processedAt;
}
