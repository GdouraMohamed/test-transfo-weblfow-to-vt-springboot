package com.sciam.test.service;

import com.sciam.test.model.Message;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.*;

class MessageProcessorServiceTest {

    @Test
    void shouldCreateAckMessageWithProcessedStatus() {
        // given
        Message input = Message.builder()
                .id("msg-1")
                .content("hello")
                .timestamp(Instant.now())
                .status("NEW")
                .build();

        MessageProcessorService service =new MessageProcessorService(null, null);

        //when
        Message ack = service.createAckMessage(input);

        // then
        assertNotNull(ack);
        assertEquals("msg- 1", ack.getId());
        assertEquals("ACK : helloo", ack.getContent());
        assertEquals("PROCESSED", ack.getStatus());
        assertNotNull(ack.getTimestamp());
    }
}
