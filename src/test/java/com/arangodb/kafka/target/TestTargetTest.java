package com.arangodb.kafka.target;

import com.arangodb.kafka.target.dlq.DlqTarget;
import org.apache.kafka.connect.runtime.SinkConnectorConfig;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Kafka deletes topics asynchronously: a broker may keep accepting writes to a
 * deleted topic after a topic with the same name was recreated elsewhere, so
 * records produced in that window are lost. Each target therefore must use
 * topic names that were never used before.
 */
class TestTargetTest {

    @Test
    void topicNameIsUniquePerInstance() {
        TestTarget first = new BaseTarget("name");
        TestTarget second = new BaseTarget("name");

        assertThat(first.getTopicName())
                .startsWith("name")
                .isNotEqualTo(second.getTopicName());
        assertThat(first.getConfig())
                .containsEntry(SinkConnectorConfig.TOPICS_CONFIG, first.getTopicName());
    }

    @Test
    void dlqTopicNameIsUniquePerInstance() {
        Map<String, String> first = new DlqTarget("name").getConfig();
        Map<String, String> second = new DlqTarget("name").getConfig();

        assertThat(first.get(SinkConnectorConfig.DLQ_TOPIC_NAME_CONFIG))
                .startsWith("name")
                .isNotEqualTo(second.get(SinkConnectorConfig.DLQ_TOPIC_NAME_CONFIG));
    }
}
