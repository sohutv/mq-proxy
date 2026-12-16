package com.sohu.tv.mq.proxy.consumer.model;

import lombok.Data;

@Data
public class MQOffset {
    private String brokerName;
    private int queueId;
    private long startOffset;
    private long endOffset;
}
