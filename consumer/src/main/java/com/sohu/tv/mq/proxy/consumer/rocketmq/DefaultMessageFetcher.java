package com.sohu.tv.mq.proxy.consumer.rocketmq;

import com.sohu.tv.mq.proxy.consumer.model.FetchRequest;
import com.sohu.tv.mq.proxy.consumer.model.FetchResult;
import com.sohu.tv.mq.proxy.model.MQProxyResponse;
import io.micrometer.core.instrument.Metrics;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

@Component
public class DefaultMessageFetcher implements MessageFetcher {

    @Autowired
    private PullMessageFetcher pullMessageFetcher;

    @Autowired
    private PopMessageFetcher popMessageFetcher;

    @Override
    public MQProxyResponse<FetchResult> fetch(FetchRequest request) throws Exception {
        long startTime = System.currentTimeMillis();
        MQProxyResponse<FetchResult> response = getMessageFetcher(request).fetch(request);
        recordMetrics(request, response, System.currentTimeMillis() - startTime);
        return response;
    }

    @Override
    public MQProxyResponse<String> commitAck(FetchRequest request) throws Exception {
        return getMessageFetcher(request).commitAck(request);
    }

    public MessageFetcher getMessageFetcher(FetchRequest request) {
        return request.isPop() ? popMessageFetcher : pullMessageFetcher;
    }

    // 记录指标
    public void recordMetrics(FetchRequest request, MQProxyResponse<FetchResult> fetchResponse, long cost) {
        String consumer = request.getConsumer();
        if (request.getLiteTopic() != null) {
            consumer = request.getTopic();
        }
        boolean hasMessage = false;
        Object fetchResult = fetchResponse.getResult();
        if (fetchResult != null && fetchResult instanceof FetchResult) {
            FetchResult result = (FetchResult) fetchResult;
            hasMessage = result.getMsgListSize() > 0 || result.getRetryMsgListSize() > 0;
        }
        Metrics.timer("custom_fetch_message_cost",
                "consumer", consumer,
                "fetchType", request.isPop() ? "pop" : "pull",
                "consumeType", request.getClientId() != null ? "broadcast" : "cluster",
                "status", String.valueOf(fetchResponse.getStatus()),
                "result", hasMessage ? "hasMessage" : "noMessage"
        ).record(cost, TimeUnit.MILLISECONDS);
    }
}
