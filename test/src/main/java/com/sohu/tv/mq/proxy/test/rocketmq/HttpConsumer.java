package com.sohu.tv.mq.proxy.test.rocketmq;

import com.sohu.tv.mq.proxy.model.MQProxyResponse;
import com.sohu.tv.mq.proxy.producer.web.param.TestParam;
import com.sohu.tv.mq.proxy.test.model.FetchResult;
import com.sohu.tv.mq.proxy.test.model.Message;
import org.apache.commons.lang3.StringUtils;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpMethod;
import org.springframework.web.client.RestTemplate;

import java.net.URI;
import java.util.List;

/**
 * @author: yongfeigao
 * @date: 2022/7/12 10:09
 */
public class HttpConsumer extends HttpMQ {

    private boolean supportCookie;

    private String requestId;

    protected String uri;

    private boolean printDelayMsg;

    public HttpConsumer(RestTemplate restTemplate, TestParam testParam) {
        super(restTemplate, testParam.getGroup(), testParam.getTopic());
        this.supportCookie = testParam.isSupportCookie();
        if (supportCookie) {
            uri = "/mq/message?topic=" + topic + "&consumer=" + group;
        } else {
            uri = "/mq/message?topic=" + topic + "&consumer=" + group + "&requestId={requestId}";
        }
        if (testParam.isPop()) {
            uri += "&pop=true";
        }
        if (StringUtils.isNotBlank(testParam.getLiteTopic())) {
            uri += "&liteTopic=" + testParam.getLiteTopic();
        }
        if (testParam.isOrderConsume()) {
            uri += "&orderConsume=true";
        }
        this.printDelayMsg = testParam.isPrintDelayMsg();
    }

    @Override
    protected long run() {
        MQProxyResponse<FetchResult> response = null;
        if (supportCookie) {
            response = restTemplate.exchange(uri, HttpMethod.GET, null,
                    new ParameterizedTypeReference<MQProxyResponse<FetchResult>>() {
                    }).getBody();
        } else {
            URI uri = buildURI();
            response = restTemplate.exchange(uri, HttpMethod.GET, null,
                    new ParameterizedTypeReference<MQProxyResponse<FetchResult>>() {
                    }).getBody();
        }
        if (response.ok()) {
            FetchResult fetchResult = response.getResult();
            this.requestId = fetchResult.getRequestId();
            if (printDelayMsg) {
                if (fetchResult.getMsgList() != null) {
                    List<Message> msgList = fetchResult.getMsgList();
                    log.debug("consumer:{} receive:{}", group, msgList.size());
                    for (Message msg : msgList) {
                        long delay = System.currentTimeMillis() - msg.getTimestamp();
                        if (delay > 1000) {
                            log.warn("consumer:{} receive expired message:{} delay:{}ms", group, msg, delay);
                        }
                    }
                } else {
                    log.debug("consumer:{} queueInfo:{}", group, fetchResult.getQueueInfo());
                }
            }
            return fetchResult.getMsgListSize() + fetchResult.getRetryMsgListSize();
        } else {
            log.warn("consumer:{} response error:{}", group, response.getMessage());
        }
        return 0;
    }

    protected URI buildURI() {
        return restTemplate.getUriTemplateHandler().expand(uri, requestId);
    }

    @Override
    protected void stop() {
        if (requestId == null) {
            return;
        }
        String url = null;
        if (supportCookie) {
            url = "/mq/ack?topic=" + topic + "&consumer=" + group;
        } else {
            url = "/mq/ack?topic=" + topic + "&consumer=" + group + "&requestId={requestId}";
        }
        URI uri = restTemplate.getUriTemplateHandler().expand(url, requestId);
        MQProxyResponse<?> response = restTemplate.getForObject(uri, MQProxyResponse.class);
        if (!response.ok()) {
            log.warn("consumer:{} ack error:{}", group, response.getMessage());
        }
    }

    public boolean isSupportCookie() {
        return supportCookie;
    }
}
