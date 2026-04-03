package com.kafka.controller;

import com.kafka.config.KafkaTopics;
import com.kafka.service.KafkaConsumerReplayService;
import com.kafka.service.KafkaProducer;
import com.kafka.util.KafkaMessageStore;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.*;

import java.util.*;

/**
 * Kafka Controller - Spring Boot 2.7.18 + JDK 8 版本
 * 包含 12 种常见 Kafka 使用场景
 */
@Tag(name = "Kafka 演示")
@RestController
@RequestMapping("/kafka")
@RequiredArgsConstructor
@Slf4j
public class KafkaController {

    private final KafkaProducer kafkaProducer;
    private final KafkaMessageStore messageStore;
    private final KafkaConsumerReplayService replayService;

    // ====================== 公共接口 ======================

    /**
     * 查询所有消息记录（前端轮询使用）
     */
    @GetMapping("/messages")
    @Operation(summary = "查询所有消息记录")
    public List<KafkaMessageStore.MsgRecord> getAllMessages() {
        return messageStore.getAll();
    }

    /**
     * 查询指定 Topic 的消息记录
     */
    @GetMapping("/messages/{topic}")
    @Operation(summary = "查询指定 Topic 的消息记录")
    public List<KafkaMessageStore.MsgRecord> getByTopic(@PathVariable String topic) {
        return messageStore.getByTopic(topic.replace("_", "."));
    }

    /**
     * 清空所有消息记录
     */
    @DeleteMapping("/messages")
    @Operation(summary = "清空消息记录")
    // JDK 8 写法：使用双大括号初始化
    public Map<String, String> clearMessages() {
        return new HashMap<String, String>() {{
            put("msg", "已清空");
        }};
    }

    // ====================== 场景 1：点对点消息 ======================
    @PostMapping("/p2p")
    @Operation(summary = "点对点消息（一对一）")
    public Map<String, Object> sendP2P(@RequestBody Map<String, String> body) {
        log.info("点对点消息：{}", body);
        String msg = body.getOrDefault("message", "Hello P2P " + System.currentTimeMillis());
        kafkaProducer.sendPointToPoint(msg);
        return new HashMap<String, Object>() {{
            put("scene", "点对点消息");
            put("topic", KafkaTopics.POINT_TO_POINT);
            put("message", msg);
            put("desc", "同一消费者组内，只有一个消费者实例会收到此消息");
        }};
    }

    // ====================== 场景 2：广播消息 ======================
    @PostMapping("/broadcast")
    @Operation(summary = "广播消息（一对多）")
    public Map<String, Object> sendBroadcast(@RequestBody Map<String, String> body) {
        String msg = body.getOrDefault("message", "广播消息 " + System.currentTimeMillis());
        kafkaProducer.sendBroadcast(msg);
        return new HashMap<String, Object>() {{
            put("scene", "广播消息");
            put("topic", KafkaTopics.BROADCAST);
            put("message", msg);
            put("desc", "不同消费者组都会各自收到完整消息，互不影响");
        }};
    }

    // ====================== 场景 3：应用解耦 ======================
    @PostMapping("/decouple/order")
    @Operation(summary = "应用解耦 - 发布订单事件")
    public Map<String, Object> placeOrder(@RequestBody Map<String, Object> body) {
        String orderId = UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        String product = (String) body.getOrDefault("product", "商品A");
        int qty = (int) body.getOrDefault("qty", 1);

        kafkaProducer.sendOrderEvent(orderId, product, qty);
        return new HashMap<String, Object>() {{
            put("scene", "应用解耦");
            put("orderId", orderId);
            put("product", product);
            put("qty", qty);
            put("desc", "订单事件已发布，库存服务和通知服务将各自独立消费");
        }};
    }

    // ====================== 场景 4：异步处理 ======================
    @PostMapping("/async/email")
    @Operation(summary = "异步处理 - 邮件任务")
    public Map<String, Object> sendEmailAsync(@RequestBody Map<String, String> body) {
        String to = body.getOrDefault("to", "user@example.com");
        String subject = body.getOrDefault("subject", "欢迎注册");

        kafkaProducer.sendEmailTask(to, subject);
        return new HashMap<String, Object>() {{
            put("scene", "异步处理");
            put("to", to);
            put("subject", subject);
            put("desc", "接口已立即返回，邮件将由消费者异步发送（模拟耗时500ms）");
        }};
    }

    // ====================== 场景 5：流量削峰 ======================
    @PostMapping("/peak-shaving/seckill")
    @Operation(summary = "流量削峰 - 秒杀场景")
    public Map<String, Object> seckill(@RequestBody Map<String, Object> body) {
        String itemId = (String) body.getOrDefault("itemId", "ITEM-" + System.currentTimeMillis() % 1000);
        int count = Math.min((int) body.getOrDefault("count", 10), 50);
        int sent = kafkaProducer.sendSeckillBurst(itemId, count);

        return new HashMap<String, Object>() {{
            put("scene", "流量削峰");
            put("itemId", itemId);
            put("sent", sent);
            put("desc", sent + " 条秒杀请求已进入 Kafka，消费者将匀速处理");
        }};
    }

    // ====================== 场景 6：并发处理 ======================
    @PostMapping("/concurrent/log")
    @Operation(summary = "并发处理 - 多分区并行")
    public Map<String, Object> sendLog(@RequestBody Map<String, Object> body) {
        String content = (String) body.getOrDefault("content", "日志内容 " + System.currentTimeMillis());
        int partitionKey = (int) body.getOrDefault("partitionKey", (int) (Math.random() * 100));

        kafkaProducer.sendConcurrentLog(content, partitionKey);
        return new HashMap<String, Object>() {{
            put("scene", "并发处理");
            put("content", content);
            put("partitionKey", partitionKey);
            put("desc", "3个分区×3个消费者线程并行消费，实现高吞吐");
        }};
    }

    // ====================== 场景 7：数据同步 ======================
    @PostMapping("/sync/db-change")
    @Operation(summary = "数据同步 - 模拟CDC事件")
    public Map<String, Object> dbChange(@RequestBody Map<String, String> body) {
        String table = body.getOrDefault("table", "user");
        String op = body.getOrDefault("op", "UPDATE");
        String record = body.getOrDefault("record", "{\"id\":1,\"name\":\"张三\"}");

        kafkaProducer.sendDbSyncEvent(table, op, record);
        return new HashMap<String, Object>() {{
            put("scene", "数据同步");
            put("table", table);
            put("op", op);
            put("record", record);
            put("desc", "模拟 Binlog 变更事件，消费者同步到缓存/ES/从库");
        }};
    }

    // ====================== 场景 8：用户行为追踪 ======================
    @PostMapping("/track/action")
    @Operation(summary = "用户行为追踪 - 埋点上报")
    public Map<String, Object> trackAction(@RequestBody Map<String, String> body) {
        String userId = body.getOrDefault("userId", "user_" + (int) (Math.random() * 1000));
        String action = body.getOrDefault("action", "CLICK");
        String page = body.getOrDefault("page", "/home");

        kafkaProducer.trackUserAction(userId, action, page);
        return new HashMap<String, Object>() {{
            put("scene", "用户行为追踪");
            put("userId", userId);
            put("action", action);
            put("page", page);
            put("desc", "用户行为事件已上报，消费者写入数据仓库用于分析");
        }};
    }

    // ====================== 场景 9：死信队列 ======================
    @PostMapping("/dlq/send")
    @Operation(summary = "死信队列演示")
    public Map<String, Object> sendDlqDemo(@RequestBody Map<String, Object> body) {
        String message = (String) body.getOrDefault("message", "测试消息 " + System.currentTimeMillis());
        boolean shouldFail = (boolean) body.getOrDefault("shouldFail", false);

        kafkaProducer.sendToDlqDemo(message, shouldFail);
        return new HashMap<String, Object>() {{
            put("scene", "死信队列");
            put("message", message);
            put("shouldFail", shouldFail);
            put("desc", shouldFail ? "消费者将失败，消息会转入死信队列" : "消费者将正常消费此消息");
        }};
    }

    // ====================== 场景 10：延迟消息 ======================
    @PostMapping("/delay/send")
    @Operation(summary = "延迟消息")
    public Map<String, Object> sendDelay(@RequestBody Map<String, Object> body) {
        String message = (String) body.getOrDefault("message", "订单超时提醒");
        int delaySeconds = Math.min((int) body.getOrDefault("delaySeconds", 5), 30);

        kafkaProducer.sendDelayMessage(message, delaySeconds);
        return new HashMap<String, Object>() {{
            put("scene", "延迟消息");
            put("message", message);
            put("delaySeconds", delaySeconds);
            put("desc", "消息将在 " + delaySeconds + " 秒后到达消费者（普通线程实现）");
        }};
    }

    // ====================== 场景 11：消息回溯 ======================
    @PostMapping("/replay/produce")
    @Operation(summary = "消息回溯 - 发送历史消息")
    public Map<String, Object> sendReplay(@RequestBody Map<String, Object> body) {
        int count = Math.min((int) body.getOrDefault("count", 5), 20);
        int sent = kafkaProducer.sendReplayMessages(count);

        return new HashMap<String, Object>() {{
            put("scene", "消息回溯");
            put("sent", sent);
            put("desc", "已发送 " + sent + " 条历史消息，可通过重置 Offset 重新消费");
        }};
    }

    @PostMapping("/replay/reset-offset")
    @Operation(summary = "消息回溯 - 重置 Offset 到最早")
    public Map<String, Object> resetOffset() {
        replayService.resetOffsetToEarliest();
        return new HashMap<String, Object>() {{
            put("scene", "消息回溯");
            put("desc", "Offset 已重置到最早，消费者将重新消费所有历史消息");
        }};
    }

    // ====================== 场景 12：事务消息 ======================
    @PostMapping("/transaction/send")
    @Operation(summary = "事务消息（Exactly Once）")
    public Map<String, Object> sendTransactional(@RequestBody Map<String, Object> body) {
        // JDK 8 写法：使用 Arrays.asList 替代 List.of
        @SuppressWarnings("unchecked")
        List<String> messages = (List<String>) body.getOrDefault("messages", Arrays.asList("事务消息1", "事务消息2", "事务消息3"));
        boolean rollback = (boolean) body.getOrDefault("rollback", false);

        try {
            kafkaProducer.sendTransactional(messages, rollback);
            return new HashMap<String, Object>() {{
                put("scene", "事务消息");
                put("status", "COMMITTED");
                put("messages", messages);
                put("desc", "事务提交成功，" + messages.size() + " 条消息均已写入 Kafka");
            }};
        } catch (Exception e) {
            return new HashMap<String, Object>() {{
                put("scene", "事务消息");
                put("status", "ROLLED_BACK");
                put("messages", messages);
                put("desc", "事务回滚！所有消息均已撤回，消费者不会收到任何消息");
            }};
        }
    }
}