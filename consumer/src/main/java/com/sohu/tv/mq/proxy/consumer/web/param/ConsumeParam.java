package com.sohu.tv.mq.proxy.consumer.web.param;

import jakarta.validation.constraints.NotBlank;
import lombok.Data;


/**
 * 消费请求参数
 * @author: yongfeigao
 * @date: 2022/6/9 14:23
 */
@Data
public class ConsumeParam {
    @NotBlank
    private String topic;
    @NotBlank
    private String consumer;
    // 广播消费时客户端唯一id
    private String clientId;
    // 确认上次消费成功的标识
    private String requestId;
    // 是否使用cookie
    private boolean useCookie;
    // 客户端ip: 用于记录当前哪个客户端在消费队列
    private String clientIp;
    // 轻量topic
    private String liteTopic;

    private Integer maxPullSize;
    private Long consumeTimeout;
    private Long pullTimeout;

    private boolean pop;

    // 是否原始消息，原始消息不进行反序列化，直接返回给客户端
    private boolean rawMessage;

    // 是否顺序消费
    private boolean orderConsume;

    // 时间范围，时间戳
    private long startTime;
    private long endTime;

    // watch等待时间，单位毫秒
    private Long watchWaitTime;

    public boolean isClientIpBlank() {
        if (clientIp == null) {
            return true;
        }
        clientIp = clientIp.trim();
        return clientIp.length() == 0;
    }

    public String getClientName() {
        return clientId == null ? consumer : consumer + "_" + clientId;
    }
}
