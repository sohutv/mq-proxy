package com.sohu.tv.mq.proxy.producer.web.param;

import lombok.Data;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/**
 * 消息参数
 * @author: yongfeigao
 * @date: 2022/6/23 10:19
 */
@Data
public class MessageParam {
    // 生产者
    @NotBlank
    private String producer;

    // 消息体
    @NotBlank
    private String message;

    // 消息keys
    private String keys;

    // 延迟级别
    @Min(1)
    @Max(18)
    private Integer delayLevel;

    // 定时发送时间戳
    private Long deliveryTimestamp;

    // 如果发送失败后，异步重试次数，默认不重试
    @Min(1)
    @Max(10)
    private Integer asyncRetryTimesIfSendFailed;

    // 发送有序消息id
    private String orderId;

    // 是否顺序轮训发送
    private boolean roundRobin;
    @Deprecated
    private boolean ordered;

    private String clientIp;

    // 轻量topic列表，逗号分隔
    private String liteTopics;

    public boolean isOrderIdEmpty() {
        if (orderId == null) {
            return true;
        }
        orderId = orderId.trim();
        return orderId.isEmpty();
    }
}
