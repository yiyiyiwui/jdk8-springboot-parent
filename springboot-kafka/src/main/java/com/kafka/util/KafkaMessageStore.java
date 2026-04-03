package com.kafka.util;

import lombok.Data;
import lombok.var;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

@Component
public class KafkaMessageStore {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    @Data
    public static class MsgRecord {
        private long id;
        private String topic;
        private String payload;
        private String time;
        private String direction;   // PRODUCE / CONSUME
        private String tag;

        public MsgRecord(long id, String topic, String payload, String direction, String tag) {
            this.id = id;
            this.topic = topic;
            this.payload = payload;
            this.direction = direction;
            this.tag = tag;
            this.time = LocalDateTime.now().format(FMT);
        }
    }

    private static long SEQ = 0;
    private final Map<String, CopyOnWriteArrayList<MsgRecord>> store = new ConcurrentHashMap<>();

    public synchronized void addProduce(String topic, String payload, String tag) {
        add(topic, payload, "PRODUCE", tag);
    }

    public synchronized void addConsume(String topic, String payload, String tag) {
        add(topic, payload, "CONSUME", tag);
    }

    private void add(String topic, String payload, String direction, String tag) {
        var list = store.computeIfAbsent(topic, k -> new CopyOnWriteArrayList<>());
        list.add(0, new MsgRecord(++SEQ, topic, payload, direction, tag));
        if (list.size() > 200) {
            list.subList(200, list.size()).clear();
        }
    }

    public List<MsgRecord> getByTopic(String topic) {
        return store.getOrDefault(topic, new CopyOnWriteArrayList<>());
    }

    public List<MsgRecord> getAll() {
        return store.values().stream()
                .flatMap(List::stream)
                .sorted((a, b) -> Long.compare(b.getId(), a.getId()))
                .collect(Collectors.toList());
    }

    public void clear() {
        store.clear();
    }
}