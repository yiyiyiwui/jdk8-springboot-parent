package com.kafka.service;

import com.kafka.config.KafkaTopics;
import com.kafka.util.KafkaMessageStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaConsumer {

    private final KafkaMessageStore store;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @KafkaListener(topics = KafkaTopics.POINT_TO_POINT, groupId = "group-p2p")
    public void consumePointToPoint(String message) {
        log.info("[点对点] 消费: {}", message);
        store.addConsume(KafkaTopics.POINT_TO_POINT, message, "已消费");
    }

    @KafkaListener(topics = KafkaTopics.BROADCAST, groupId = "group-broadcast-A")
    public void consumeBroadcastA(String message) {
        log.info("[广播-A] 消费: {}", message);
        store.addConsume(KafkaTopics.BROADCAST, "[消费者组A] " + message, "广播-组A");
    }

    @KafkaListener(topics = KafkaTopics.BROADCAST, groupId = "group-broadcast-B")
    public void consumeBroadcastB(String message) {
        log.info("[广播-B] 消费: {}", message);
        store.addConsume(KafkaTopics.BROADCAST, "[消费者组B] " + message, "广播-组B");
    }

    @KafkaListener(topics = KafkaTopics.ORDER_EVENT, groupId = "group-inventory")
    public void consumeOrderForInventory(String message) {
        log.info("[解耦-库存] 处理: {}", message);
        store.addConsume(KafkaTopics.ORDER_EVENT, "[库存服务] " + message, "库存处理");
    }

    @KafkaListener(topics = KafkaTopics.ORDER_EVENT, groupId = "group-notification")
    public void consumeOrderForNotification(String message) {
        log.info("[解耦-通知] 处理: {}", message);
        store.addConsume(KafkaTopics.ORDER_EVENT, "[通知服务] " + message, "通知处理");
    }

    @KafkaListener(topics = KafkaTopics.EMAIL_TASK, groupId = "group-email")
    public void consumeEmailTask(String message) {
        try {
            Thread.sleep(500);
            log.info("[异步邮件] 发送完成: {}", message);
            store.addConsume(KafkaTopics.EMAIL_TASK, "✅ 邮件已发送: " + message, "邮件完成");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @KafkaListener(topics = KafkaTopics.SECKILL_REQUEST, groupId = "group-seckill")
    public void consumeSeckill(String message) {
        try {
            Thread.sleep(200);
            log.info("[削峰] 处理完成: {}", message);
            store.addConsume(KafkaTopics.SECKILL_REQUEST, "✅ 秒杀处理: " + message, "削峰处理");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @KafkaListener(topics = KafkaTopics.CONCURRENT_LOG, groupId = "group-concurrent", concurrency = "3")
    public void consumeConcurrentLog(ConsumerRecord<String, String> record) {
        int partition = record.partition();
        log.info("[并发] 分区{} 消费: {}", partition, record.value());
        store.addConsume(KafkaTopics.CONCURRENT_LOG,
                "[分区" + partition + "] " + record.value(), "并发-分区" + partition);
    }

    @KafkaListener(topics = KafkaTopics.DB_SYNC, groupId = "group-db-sync")
    public void consumeDbSync(String message) {
        log.info("[数据同步] 处理: {}", message);
        store.addConsume(KafkaTopics.DB_SYNC, "✅ 数据同步完成: " + message, "同步完成");
    }

    @KafkaListener(topics = KafkaTopics.USER_TRACK, groupId = "group-user-track")
    public void consumeUserTrack(String message) {
        log.info("[用户追踪] 入仓: {}", message);
        store.addConsume(KafkaTopics.USER_TRACK, "📊 行为已记录: " + message, "追踪入仓");
    }

    @KafkaListener(topics = KafkaTopics.DLQ_NORMAL, groupId = "group-dlq")
    public void consumeWithDlq(String message) {
        if (message.startsWith("FAIL::")) {
            String deadMsg = "❌ 消费失败 → 转死信: " + message.substring(6);
            kafkaTemplate.send(KafkaTopics.DLQ_DEAD, deadMsg);
            store.addConsume(KafkaTopics.DLQ_NORMAL, "转入死信: " + message, "转死信");
            store.addProduce(KafkaTopics.DLQ_DEAD, deadMsg, "死信入队");
            log.warn("[死信] 消息失败，转入死信");
        } else {
            log.info("[死信演示] 正常消费: {}", message);
            store.addConsume(KafkaTopics.DLQ_NORMAL, "✅ 正常消费: " + message, "正常消费");
        }
    }

    @KafkaListener(topics = KafkaTopics.DLQ_DEAD, groupId = "group-dlq-handler")
    public void consumeDeadLetter(String message) {
        log.warn("[死信处理] 人工处理: {}", message);
        store.addConsume(KafkaTopics.DLQ_DEAD, "🔧 人工处理死信: " + message, "死信处理");
    }

    @KafkaListener(topics = KafkaTopics.DELAY_MESSAGE, groupId = "group-delay")
    public void consumeDelayMessage(String message) {
        log.info("[延迟] 到期处理: {}", message);
        store.addConsume(KafkaTopics.DELAY_MESSAGE, "⏰ 延迟消息触发: " + message, "延迟到期");
    }

    @KafkaListener(topics = KafkaTopics.REPLAY_TOPIC, groupId = "group-replay")
    public void consumeReplay(String message) {
        log.info("[回溯] 消费: {}", message);
        store.addConsume(KafkaTopics.REPLAY_TOPIC, "📜 " + message, "已消费");
    }

    @KafkaListener(topics = KafkaTopics.TRANSACTION_TOPIC, groupId = "group-transaction")
    public void consumeTransaction(String message) {
        log.info("[事务] 消费已提交消息: {}", message);
        store.addConsume(KafkaTopics.TRANSACTION_TOPIC, "✅ 事务消息消费: " + message, "事务消费");
    }
}