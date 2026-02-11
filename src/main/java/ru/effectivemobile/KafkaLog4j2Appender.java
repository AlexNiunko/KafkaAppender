package ru.effectivemobile;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.core.*;
import org.apache.logging.log4j.core.config.plugins.*;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.LogEvent;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

@Plugin(
        name = "KafkaLog",
        category = Core.CATEGORY_NAME,
        elementType = Appender.ELEMENT_TYPE
)
public class KafkaLog4j2Appender extends AbstractAppender {

    private final Producer<String, String> producer;
    private final String topic;

    protected KafkaLog4j2Appender(String name,
                                  Filter filter,
                                  Layout<? extends Serializable> layout,
                                  boolean ignoreExceptions,
                                  Producer<String, String> producer,
                                  String topic) {
        super(name, filter, layout, ignoreExceptions);
        this.producer = producer;
        this.topic = topic;
    }

    @Override
    public void append(LogEvent event) {

        String msg = new String(getLayout().toByteArray(event), StandardCharsets.UTF_8);
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, msg);
        producer.send(record);
    }

    @PluginFactory
    public static KafkaLog4j2Appender createAppender(
            @PluginAttribute("name") String name,
            @PluginAttribute("bootstrapServers") String bootstrapServers,
            @PluginAttribute("clientId") String clientId,
            @PluginAttribute("topic") String topic,
            @PluginElement("Layout") Layout<? extends Serializable> layout,
            @PluginElement("Filter") Filter filter) {

        if (name == null) {
            LOGGER.error("KafkaLog4j2Appender: name is required");
            return null;
        }
        if (topic == null) {
            LOGGER.error("KafkaLog4j2Appender: topic is required");
            return null;
        }

        if (layout == null) {
            layout = PatternLayout.newBuilder()
                    .withPattern("%d{ISO8601} %-5p [%t] %c - %m%n")
                    .build();
        }

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers != null ? bootstrapServers : "localhost:9092");
        props.put(ProducerConfig.CLIENT_ID_CONFIG,
                clientId != null ? clientId : "log4j2-kafka-appender");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        Producer<String, String> producer = new KafkaProducer<>(props);

        return new KafkaLog4j2Appender(name, filter, layout, true, producer, topic);
    }

    @Override
    public void stop() {
        super.stop();
        if (producer != null) {
            producer.close();
        }
    }
}

