package com.kafka.service;

import com.kafka.config.KafkaTopics;
import com.kafka.util.KafkaMessageStore;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
public class KafkaProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTemplate<String, String> txKafkaTemplate;
    private final KafkaMessageStore store;

    public KafkaProducer(
            @Qualifier("kafkaTemplate") KafkaTemplate<String, String> kafkaTemplate,
            @Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, String> txKafkaTemplate,
            KafkaMessageStore store) {
        this.kafkaTemplate = kafkaTemplate;
        this.txKafkaTemplate = txKafkaTemplate;
        this.store = store;
    }

    public void sendPointToPoint(String message) {
        kafkaTemplate.send(KafkaTopics.POINT_TO_POINT, message);
        store.addProduce(KafkaTopics.POINT_TO_POINT, message, "点对点");
        log.info("[点对点] 发送: {}", message);
    }

    public void sendBroadcast(String message) {
        kafkaTemplate.send(KafkaTopics.BROADCAST, message);
        store.addProduce(KafkaTopics.BROADCAST, message, "广播");
        log.info("[广播] 发送: {}", message);
    }

    public void sendOrderEvent(String orderId, String product, int qty) {
        String payload = String.format(
                "{\"orderId\":\"%s\",\"product\":\"%s\",\"qty\":%d,\"ts\":%d}",
                orderId, product, qty, System.currentTimeMillis());
        kafkaTemplate.send(KafkaTopics.ORDER_EVENT, orderId, payload);
        store.addProduce(KafkaTopics.ORDER_EVENT, payload, "订单事件");
        log.info("[解耦] 订单事件发布: {}", payload);
    }

    public void sendEmailTask(String to, String subject) {
        String payload = String.format(
                "{\"to\":\"%s\",\"subject\":\"%s\",\"taskId\":\"%s\"}",
                to, subject, UUID.randomUUID().toString().substring(0, 8));
        kafkaTemplate.send(KafkaTopics.EMAIL_TASK, payload);
        store.addProduce(KafkaTopics.EMAIL_TASK, payload, "异步邮件");
        log.info("[异步] 邮件任务入队: {}", payload);
    }

    public int sendSeckillBurst(String itemId, int count) {
        for (int i = 1; i <= count; i++) {
            String payload = String.format(
                    "{\"itemId\":\"%s\",\"userId\":\"user_%d\",\"reqNo\":\"%s\"}",
                    itemId, i, UUID.randomUUID().toString().substring(0, 6));
            kafkaTemplate.send(KafkaTopics.SECKILL_REQUEST, itemId, payload);
            store.addProduce(KafkaTopics.SECKILL_REQUEST, payload, "削峰 " + i);
        }
        log.info("[削峰] 批量发送 {} 条", count);
        return count;
    }

    public void sendConcurrentLog(String logContent, int partitionKey) {
        String key = "partition-" + (Math.abs(partitionKey) % 3);
        kafkaTemplate.send(KafkaTopics.CONCURRENT_LOG, key, logContent);
        store.addProduce(KafkaTopics.CONCURRENT_LOG, logContent, "分区" + (Math.abs(partitionKey) % 3));
        log.info("[并发] 发送到 key={}: {}", key, logContent);
    }

    public void sendDbSyncEvent(String table, String op, String record) {
        String payload = String.format(
                "{\"table\":\"%s\",\"op\":\"%s\",\"data\":%s,\"ts\":%d}",
                table, op, record, System.currentTimeMillis());
        kafkaTemplate.send(KafkaTopics.DB_SYNC, table, payload);
        store.addProduce(KafkaTopics.DB_SYNC, payload, "数据同步 " + op);
        log.info("[数据同步] {} {}", table, op);
    }

    public void trackUserAction(String userId, String action, String page) {
        String payload = String.format(
                "{\"userId\":\"%s\",\"action\":\"%s\",\"page\":\"%s\",\"ts\":%d,\"sessionId\":\"%s\"}",
                userId, action, page, System.currentTimeMillis(), UUID.randomUUID().toString().substring(0, 8));
        kafkaTemplate.send(KafkaTopics.USER_TRACK, userId, payload);
        store.addProduce(KafkaTopics.USER_TRACK, payload, "用户追踪");
        log.info("[追踪] 用户行为: {}", payload);
    }

    public void sendToDlqDemo(String message, boolean shouldFail) {
        String payload = shouldFail ? "FAIL::" + message : message;
        kafkaTemplate.send(KafkaTopics.DLQ_NORMAL, payload);
        store.addProduce(KafkaTopics.DLQ_NORMAL, payload, shouldFail ? "预计失败" : "正常");
        log.info("[死信] 发送: {}", payload);
    }

    public void sendDelayMessage(String message, int delaySeconds) {
        final String payload = String.format(
                "{\"message\":\"%s\",\"executeAt\":%d,\"delaySeconds\":%d}",
                message, Instant.now().plusSeconds(delaySeconds).toEpochMilli(), delaySeconds);

        new Thread(() -> {
            try {
                TimeUnit.SECONDS.sleep(delaySeconds);
                kafkaTemplate.send(KafkaTopics.DELAY_MESSAGE, payload);
                store.addProduce(KafkaTopics.DELAY_MESSAGE, payload, "延迟" + delaySeconds + "s");
                log.info("[延迟] {}秒后投递成功", delaySeconds);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.warn("[延迟] 投递异常: {}", e.getMessage());
            }
        }, "delay-sender").start();

        store.addProduce(KafkaTopics.DELAY_MESSAGE, "【已调度】将在 " + delaySeconds + "s 后发送", "延迟调度");
        log.info("[延迟] 已调度 {} 秒任务", delaySeconds);
    }

    public int sendReplayMessages(int count) {
        for (int i = 1; i <= count; i++) {
            String payload = "历史消息 #" + i + " [" + System.currentTimeMillis() + "]";
            kafkaTemplate.send(KafkaTopics.REPLAY_TOPIC, payload);
            store.addProduce(KafkaTopics.REPLAY_TOPIC, payload, "可回溯");
        }
        log.info("[回溯] 已发送 {} 条历史消息", count);
        return count;
    }

    @Transactional("kafkaTransactionManager")
    public void sendTransactional(List<String> messages, boolean rollback) {
        log.info("[事务] 开始发送 {} 条消息", messages.size());
        for (int i = 0; i < messages.size(); i++) {
            String payload = messages.get(i);
            txKafkaTemplate.send(KafkaTopics.TRANSACTION_TOPIC, payload);
            store.addProduce(KafkaTopics.TRANSACTION_TOPIC, payload, "事务 " + (i + 1));
            log.info("[事务] 发送第 {} 条", i + 1);
        }

        if (rollback) {
            log.warn("[事务] 主动回滚！");
            throw new RuntimeException("事务回滚演示");
        }
        log.info("[事务] 事务提交成功");
    }
}