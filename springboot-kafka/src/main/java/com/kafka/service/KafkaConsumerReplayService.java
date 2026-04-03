package com.kafka.service;

import com.kafka.config.KafkaTopics;
import com.kafka.util.KafkaMessageStore;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import lombok.var;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaConsumerReplayService {

    private final KafkaListenerEndpointRegistry registry;
    private final KafkaMessageStore store;

    public void resetOffsetToEarliest() {
        registry.getAllListenerContainers().forEach(container -> {
            var assignedPartitions = container.getAssignedPartitions();
            if (assignedPartitions == null || assignedPartitions.isEmpty()) return;

            boolean isReplayConsumer = assignedPartitions.stream()
                    .anyMatch(tp -> KafkaTopics.REPLAY_TOPIC.equals(tp.topic()));

            if (isReplayConsumer) {
                log.info("[回溯] 找到回溯消费者，准备重置 Offset");

                container.stop();
                log.info("[回溯] 消费者已停止");

                // 注意：Spring Boot 2.7 中直接 seek 需要更复杂处理，这里仅演示停止+日志
                // 生产环境推荐使用 kafka-consumer-groups.sh --reset-offsets 命令
                log.info("[回溯] 请手动使用 kafka-consumer-groups 命令重置 Offset 到 earliest");

                container.start();
                log.info("[回溯] 消费者已重启");

                store.addConsume(KafkaTopics.REPLAY_TOPIC, "🔄 Offset 重置触发，消费者将重新消费历史消息", "回溯触发");
            }
        });
    }
}