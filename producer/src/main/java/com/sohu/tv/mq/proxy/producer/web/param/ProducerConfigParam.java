package com.sohu.tv.mq.proxy.producer.web.param;

import lombok.Data;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/**
 * 生产者配置
 *
 * @author: yongfeigao
 * @date: 2026/7/24 17:55
 */
@Data
public class ProducerConfigParam {

    @NotBlank
    private String producer;

    // 是否开启trace
    @Min(0)
    @Max(1)
    private Integer traceEnabled;
}
