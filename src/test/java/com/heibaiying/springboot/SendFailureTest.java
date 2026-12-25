package com.heibaiying.springboot;

import com.heibaiying.springboot.controller.SendMsgController;
import com.heibaiying.springboot.producer.KafkaCustomProducer;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SendFailureTest {
    @Test
    void unavailableBrokerDoesNotReportSuccess() {
        KafkaCustomProducer producer = mock(KafkaCustomProducer.class);
        var controller = new SendMsgController(producer, null, null);
        when(producer.sendMessage(anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker unavailable")))
                .thenThrow(new org.apache.kafka.common.errors.TimeoutException("no metadata"));
        assertEquals(503, controller.sendSimple().getStatusCode().value());
        assertEquals(503, controller.sendSimple().getStatusCode().value());
    }
}
