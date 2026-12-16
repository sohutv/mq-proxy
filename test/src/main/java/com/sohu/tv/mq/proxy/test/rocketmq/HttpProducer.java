package com.sohu.tv.mq.proxy.test.rocketmq;

import com.sohu.tv.mq.proxy.model.MQProxyResponse;
import com.sohu.tv.mq.proxy.producer.web.param.TestParam;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpMethod;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.client.RestTemplate;

import java.net.URI;
import java.util.concurrent.atomic.AtomicLong;

/**
 * @author: yongfeigao
 * @date: 2022/7/11 18:09
 */
public class HttpProducer extends HttpMQ {

    private URI uri;

    public static final String MESSAGE = "消息test";

    public static final AtomicLong msgIndex = new AtomicLong();

    public HttpProducer(RestTemplate restTemplate, TestParam testParam) {
        super(restTemplate, testParam.getGroup(), testParam.getTopic());
        String uriStr = "/mq/produce?producer=" + testParam.getGroup();
        if(testParam.getLiteTopic() != null) {
            uriStr += "&liteTopics=" + testParam.getLiteTopic();
        }
        uri = restTemplate.getUriTemplateHandler().expand(uriStr);
    }

    @Override
    public long run() {
        MultiValueMap<String, String> map = new LinkedMultiValueMap<String, String>();
        String message = MESSAGE + msgIndex.getAndIncrement();
        map.add("message", message);
        HttpEntity<MultiValueMap<String, String>> httpEntity = new HttpEntity<MultiValueMap<String, String>>(map, null);
        while (true) {
            MQProxyResponse<?> response =
                    restTemplate.exchange(uri, HttpMethod.POST, httpEntity, MQProxyResponse.class).getBody();
            if (response.ok()) {
                return 1;
            }
            log.warn("producer:{} retry send message:{}", getGroup(), message);
        }
    }
}
