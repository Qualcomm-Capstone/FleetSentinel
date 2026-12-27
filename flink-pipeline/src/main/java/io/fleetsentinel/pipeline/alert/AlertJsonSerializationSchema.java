package io.fleetsentinel.pipeline.alert;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.flink.api.common.serialization.SerializationSchema;

/** 관제 API가 읽는 Kafka 경보를 JSON으로 직렬화한다. */
public class AlertJsonSerializationSchema implements SerializationSchema<AlertEvent> {

    private static final long serialVersionUID = 1L;
    private transient ObjectMapper mapper;

    @Override
    public void open(InitializationContext context) {
        // Flink가 작업을 배포한 뒤 각 서브태스크에서 한 번만 생성해 재사용한다.
        mapper = new ObjectMapper();
    }

    @Override
    public byte[] serialize(AlertEvent element) {
        try {
            return mapper.writeValueAsBytes(element);
        } catch (IOException e) {
            throw new IllegalStateException("경보 JSON 직렬화 실패", e);
        }
    }
}
