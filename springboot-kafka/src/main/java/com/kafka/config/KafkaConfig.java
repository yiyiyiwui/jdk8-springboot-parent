package com.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    // ==================== 自动创建 Topic ====================
    @Bean
    public NewTopic topicP2P() {
        return TopicBuilder.name(KafkaTopics.POINT_TO_POINT).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicBroadcast() {
        return TopicBuilder.name(KafkaTopics.BROADCAST).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicOrder() {
        return TopicBuilder.name(KafkaTopics.ORDER_EVENT).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicEmail() {
        return TopicBuilder.name(KafkaTopics.EMAIL_TASK).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicSeckill() {
        return TopicBuilder.name(KafkaTopics.SECKILL_REQUEST).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicConcurrent() {
        return TopicBuilder.name(KafkaTopics.CONCURRENT_LOG).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic topicDbSync() {
        return TopicBuilder.name(KafkaTopics.DB_SYNC).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicUserTrack() {
        return TopicBuilder.name(KafkaTopics.USER_TRACK).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicDlqNormal() {
        return TopicBuilder.name(KafkaTopics.DLQ_NORMAL).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicDlqDead() {
        return TopicBuilder.name(KafkaTopics.DLQ_DEAD).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicDelay() {
        return TopicBuilder.name(KafkaTopics.DELAY_MESSAGE).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicReplay() {
        return TopicBuilder.name(KafkaTopics.REPLAY_TOPIC).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topicTransaction() {
        return TopicBuilder.name(KafkaTopics.TRANSACTION_TOPIC).partitions(1).replicas(1).build();
    }

    // ==================== 普通生产者（@Primary） ====================
    @Bean
    @Primary
    public ProducerFactory<String, String> producerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    @Primary
    public KafkaTemplate<String, String> kafkaTemplate(
            @Qualifier("producerFactory") ProducerFactory<String, String> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    // ==================== 事务生产者 ====================
    @Bean("transactionalProducerFactory")
    public ProducerFactory<String, String> transactionalProducerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "tx-producer-");
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        DefaultKafkaProducerFactory<String, String> factory = new DefaultKafkaProducerFactory<>(props);
        factory.setTransactionIdPrefix("tx-producer-");
        return factory;
    }

    @Bean("transactionalKafkaTemplate")
    public KafkaTemplate<String, String> transactionalKafkaTemplate(
            @Qualifier("transactionalProducerFactory") ProducerFactory<String, String> factory) {
        return new KafkaTemplate<>(factory);
    }

    @Bean
    public KafkaTransactionManager<String, String> kafkaTransactionManager(
            @Qualifier("transactionalProducerFactory") ProducerFactory<String, String> factory) {
        return new KafkaTransactionManager<>(factory);
    }
}