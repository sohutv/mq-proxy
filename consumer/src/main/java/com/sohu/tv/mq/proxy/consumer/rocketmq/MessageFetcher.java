package com.sohu.tv.mq.proxy.consumer.rocketmq;

import com.sohu.tv.mq.proxy.consumer.model.FetchRequest;
import com.sohu.tv.mq.proxy.consumer.model.FetchResult;
import com.sohu.tv.mq.proxy.consumer.model.Message;
import com.sohu.tv.mq.proxy.consumer.rocketmq.ConsumerManager.ConsumerProxy;
import com.sohu.tv.mq.proxy.model.MQProxyResponse;
import com.sohu.tv.mq.util.CommonUtil;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.util.CollectionUtils;

import java.util.LinkedList;
import java.util.List;

/**
 * 消息拉取器
 */
public interface MessageFetcher {

    /**
     * 拉取消息
     */
    MQProxyResponse<FetchResult> fetch(FetchRequest request) throws Exception;

    /**
     * 提交ack
     */
    MQProxyResponse<String> commitAck(FetchRequest request) throws Exception;

    /**
     * 反序列化消息
     */
    default List<Message> deserializeMessages(FetchRequest request, ConsumerProxy consumerProxy, List<MessageExt> msgList) throws Exception {
        if (CollectionUtils.isEmpty(msgList)) {
            return null;
        }
        List<Message> proxyMessages = new LinkedList<>();
        for (MessageExt msg : msgList) {
            Message message = deserializeMessage(request, consumerProxy, msg);
            if (message != null) {
                proxyMessages.add(message);
            }
        }
        return proxyMessages.isEmpty() ? null : proxyMessages;
    }

    /**
     * 反序列化消息
     */
    default Message deserializeMessage(FetchRequest request, ConsumerProxy consumerProxy, MessageExt msg) throws Exception {
        if (request.isTimeConsume() && !request.isInTimeRange(msg.getStoreTimestamp())) {
            return null;
        }
        Message message = new Message();
        if (request.isRawMessage()) {
            message.setMessage(msg.getBody());
        } else {
            message.setMessage(consumerProxy.deserialize(msg));
        }
        message.setMessageId(msg.getMsgId());
        message.setTimestamp(msg.getStoreTimestamp());
        String liteTopics = msg.getProperty(MessageConst.PROPERTY_INNER_MULTI_DISPATCH);
        message.setLiteTopics(CommonUtil.getLmqTopicInfo(msg));
        message.setOffset(msg.getQueueOffset());
        return message;
    }
}
