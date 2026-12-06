package io.github.azabaga.offer.kafka;

import io.github.azabaga.offer.application.InMemoryOfferStore;
import io.github.azabaga.offer.domain.Event;
import io.github.azabaga.offer.domain.Market;
import io.github.azabaga.offer.json.OfferJson;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.annotation.KafkaListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentHashMap;

import static io.github.azabaga.offer.kafka.KafkaUpdateConfiguration.EVENT_TOPIC;
import static io.github.azabaga.offer.kafka.KafkaUpdateConfiguration.MARKET_TOPIC;

class KafkaOfferUpdates implements ConsumerSeekAware {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaOfferUpdates.class);
    private final InMemoryOfferStore store;
    private final OfferJson json;
    private final ConcurrentMap<TopicPartition, Long> startupOffsets =
            new ConcurrentHashMap<>();

    void setStartupOffsets(Map<TopicPartition, Long> offsets) {
        startupOffsets.putAll(offsets);
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments,
                                     ConsumerSeekCallback callback) {
        assignments.forEach((partition, position) -> {
            Long offset = startupOffsets.get(partition);
            if (offset != null) {
                callback.seek(partition.topic(), partition.partition(), offset);
                startupOffsets.remove(partition, offset);
            }
        });
    }


    KafkaOfferUpdates(InMemoryOfferStore store, OfferJson json) {
        this.store = store;
        this.json = json;
    }

    @KafkaListener(id = "market-updates", idIsGroup = false, topics = MARKET_TOPIC,
            containerFactory = "offerKafkaListenerContainerFactory")
    public void updateMarket(ConsumerRecord<String, String> record) {
        Market market;
        try {
            market = json.read(record.value(), Market.class);
        } catch (RuntimeException failure) {
            LOG.warn("Skipping invalid market update at topic={} partition={} offset={}: {}",
                    record.topic(), record.partition(), record.offset(), failure.toString());
            return;
        }
        store.updateMarket(market);
    }

    @KafkaListener(id = "event-updates", idIsGroup = false, topics = EVENT_TOPIC, concurrency = "2",
            containerFactory = "offerKafkaListenerContainerFactory")
    public void updateEvent(ConsumerRecord<String, String> record) {
        Event event;
        try {
            event = json.read(record.value(), Event.class);
            if (!event.id().equals(record.key())) {
                throw new IllegalArgumentException("The event Kafka key must match the payload ID");
            }
        } catch (RuntimeException failure) {
            LOG.warn("Skipping invalid event update at topic={} partition={} offset={}: {}",
                    record.topic(), record.partition(), record.offset(), failure.toString());
            return;
        }
        store.updateEvent(event);
    }

}
