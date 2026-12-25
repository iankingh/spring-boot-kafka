package com.heibaiying.springboot.controller;

import com.heibaiying.springboot.bean.Programmer;
import com.heibaiying.springboot.constant.Topic;
import com.heibaiying.springboot.producer.KafkaCustomProducer;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.util.Date;

/**
 * @author : heibaiying
 * @description :  测试消息发送
 */
@Slf4j
@RestController
public class SendMsgController {

    private final KafkaCustomProducer producer;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public SendMsgController(KafkaCustomProducer producer,
                             KafkaTemplate<String, String> kafkaTemplate,
                             ObjectMapper objectMapper) {
        this.producer = producer;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @PostMapping("sendSimple")
    public ResponseEntity<Void> sendSimple() {
        return acknowledge(() -> producer.sendMessage(Topic.SIMPLE, "hello spring boot kafka"));
    }

    @PostMapping("sendBean")
    public ResponseEntity<Void> sendBean() throws JacksonException {
        Programmer programmer = new Programmer("xiaoming", 12, 21212.33f, new Date());
        String json = objectMapper.writeValueAsString(programmer);
        return acknowledge(() -> producer.sendMessage(Topic.BEAN, json));
    }

    @PostMapping("sendGroup")
    public ResponseEntity<Void> sendGroup() {
        return acknowledge(() -> {
            CompletableFuture<?>[] sends = new CompletableFuture<?>[4];
            for (int i = 0; i < sends.length; i++) {
                sends[i] = kafkaTemplate.send(Topic.GROUP, i, "key", "hello group " + i);
            }
            return CompletableFuture.allOf(sends);
        });
    }

    private ResponseEntity<Void> acknowledge(Supplier<CompletableFuture<?>> send) {
        try {
            send.get().get(10, TimeUnit.SECONDS);
            return ResponseEntity.ok().build();
        } catch (TimeoutException e) {
            log.warn("Kafka acknowledgement timed out", e);
            return ResponseEntity.status(504).build();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(503).build();
        } catch (ExecutionException | org.springframework.kafka.KafkaException
                 | org.apache.kafka.common.KafkaException e) {
            log.error("Kafka send failed", e);
            return ResponseEntity.status(503).build();
        }
    }
}
