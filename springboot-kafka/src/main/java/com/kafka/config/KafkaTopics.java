package com.kafka.config;

public class KafkaTopics {
    public static final String POINT_TO_POINT   = "topic.point-to-point";
    public static final String BROADCAST         = "topic.broadcast";
    public static final String ORDER_EVENT       = "topic.order-event";
    public static final String EMAIL_TASK        = "topic.email-task";
    public static final String SECKILL_REQUEST   = "topic.seckill-request";
    public static final String CONCURRENT_LOG    = "topic.concurrent-log";
    public static final String DB_SYNC           = "topic.db-sync";
    public static final String USER_TRACK        = "topic.user-track";
    public static final String DLQ_NORMAL        = "topic.dlq-normal";
    public static final String DLQ_DEAD          = "topic.dlq-dead";
    public static final String DELAY_MESSAGE     = "topic.delay-message";
    public static final String REPLAY_TOPIC      = "topic.replay";
    public static final String TRANSACTION_TOPIC = "topic.transaction";

    private KafkaTopics() {}
}