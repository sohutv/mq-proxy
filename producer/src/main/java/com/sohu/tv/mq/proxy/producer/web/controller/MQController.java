package com.sohu.tv.mq.proxy.producer.web.controller;

import com.sohu.index.tv.mq.common.Result;
import com.sohu.tv.mq.proxy.model.MQProxyResponse;
import com.sohu.tv.mq.proxy.producer.rocketmq.ProducerManager;
import com.sohu.tv.mq.proxy.producer.rocketmq.ProducerManager.ProducerProxy;
import com.sohu.tv.mq.proxy.producer.web.param.BatchMessageParam;
import com.sohu.tv.mq.proxy.producer.web.param.MessageParam;
import com.sohu.tv.mq.proxy.producer.web.param.ProducerConfigParam;
import com.sohu.tv.mq.proxy.util.WebUtil;
import com.sohu.tv.mq.util.JSONUtil;
import io.micrometer.core.instrument.Metrics;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * MQController
 *
 * @author: yongfeigao
 * @date: 2022/6/6 17:57
 */
@Slf4j
@RestController
@RequestMapping("/mq")
@CrossOrigin
public class MQController {

    @Autowired
    private ProducerManager producerManager;

    /**
     * 生产消息
     *
     * @param messageParam
     * @return
     * @throws Exception
     */
    @PostMapping("/produce")
    public MQProxyResponse<?> produce(@Valid MessageParam messageParam, HttpServletRequest request) throws Exception {
        long start = System.currentTimeMillis();
        ProducerProxy producerProxy = producerManager.getProducer(messageParam.getProducer());
        messageParam.setClientIp(WebUtil.getIp(request));
        Result<SendResult> result = producerProxy.send(messageParam);
        MQProxyResponse<?> response = buildResponse(result);
        Metrics.timer("custom_send_message_cost",
                        "topic", producerProxy.getProducer().getTopic(),
                        "result", getResultMetrics(result))
                .record(System.currentTimeMillis() - start, TimeUnit.MILLISECONDS);
        return response;
    }

    private MQProxyResponse<?> buildResponse(Result<SendResult> result) {
        if (result.isSuccess()) {
            return MQProxyResponse.buildOKResponse(result.getResult());
        }
        String exception = result.getException().toString();
        return result.isRetrying() ?
                MQProxyResponse.buildUnknownResponse(exception) : MQProxyResponse.buildErrorResponse(exception);
    }

    private String getResultMetrics(Result<SendResult> result) {
        if (result.isSuccess()) {
            return "success";
        }
        return result.isRetrying() ? "unknown" : "error";
    }

    /**
     * 批量生产消息
     */
    @PostMapping("/produce/batch")
    public MQProxyResponse<?> produceBatch(@Valid BatchMessageParam batchMessageParam, HttpServletRequest request) {
        ProducerProxy producerProxy = producerManager.getProducer(batchMessageParam.getProducer());
        List<Object> messages = JSONUtil.parseList(batchMessageParam.getMessages(), Object.class);
        if (messages == null || messages.isEmpty()) {
            return MQProxyResponse.buildParamErrorResponse("messages is empty");
        }
        List<String> messageList = messages.stream()
                .map(JSONUtil::toJSONString)
                .collect(Collectors.toList());
        return producerProxy.send(messageList, WebUtil.getIp(request));
    }

    /**
     * 生产者配置
     */
    @PostMapping("/producer/config")
    public MQProxyResponse<?> consumerConfig(ServletRequest request,
                                             @RequestBody @Valid ProducerConfigParam producerConfigParam) throws Exception {
        log.info("user:{} consumerConfig:{}", WebUtil.getUserFromAttribute(request), producerConfigParam);
        ProducerProxy producerProxy = producerManager.getProducer(producerConfigParam.getProducer());
        if (!producerProxy.getProducer().isTraceEnabled() && producerConfigParam.getTraceEnabled() == 1) {
            producerProxy.getProducer().setTraceEnabled(true);
            producerProxy.getProducer().initTrace();
        }
        return MQProxyResponse.buildOKResponse();
    }
}
