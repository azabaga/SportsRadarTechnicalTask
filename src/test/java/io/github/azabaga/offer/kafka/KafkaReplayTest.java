package io.github.azabaga.offer.kafka;

import io.github.azabaga.offer.application.InMemoryOfferStore;
import io.github.azabaga.offer.application.OfferService;
import io.github.azabaga.offer.domain.Market;
import io.github.azabaga.offer.domain.MarketOutcome;
import io.github.azabaga.offer.json.OfferJson;
import jakarta.validation.Validation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.github.azabaga.offer.domain.Status.ACTIVE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

class KafkaReplayTest {
    @Test
    void seeksToStartupBoundariesOnlyOnFirstAssignmentOfEachPartition() {
        var event = new TopicPartition("event", 0);
        var market = new TopicPartition("market", 0);
        var updates = new KafkaOfferUpdates(new InMemoryOfferStore(List.of(), List.of()), null);
        updates.setStartupOffsets(Map.of(event, 7L, market, 0L));
        var seeks = new java.util.ArrayList<String>();
        var callback = (org.springframework.kafka.listener.ConsumerSeekAware.ConsumerSeekCallback)
                java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                        new Class<?>[]{org.springframework.kafka.listener.ConsumerSeekAware.ConsumerSeekCallback.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("seek")) {
                                seeks.add(args[0] + ":" + args[1] + ":" + args[2]);
                            }
                            return null;
                        });
        updates.onPartitionsAssigned(Map.of(event, 99L), callback);
        updates.onPartitionsAssigned(Map.of(event, 100L), callback);
        updates.onPartitionsAssigned(Map.of(market, 50L), callback);
        assertEquals(List.of("event:0:7", "market:0:0"), seeks);
    }

    @Test
    void skipsInvalidRecordsAndRestoresLaterValidUpdates() throws Exception {
        var partition = new TopicPartition("event", 0);
        var event = Files.readString(Path.of("fixtures/appendix-2-event.json"));
        var market = new Market("3way", "Winner", ACTIVE, List.of(new MarketOutcome("3way-1", "Home", ACTIVE)));
        var store = new InMemoryOfferStore(List.of(market), List.of());
        var service = new OfferService(store, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        try (var consumer = new MockConsumer<String, String>("earliest");
             var validation = Validation.buildDefaultValidatorFactory()) {
            consumer.updateBeginningOffsets(Map.of(partition, 0L));
            consumer.updateEndOffsets(Map.of(partition, 4L));
            consumer.schedulePollTask(() -> {
                consumer.addRecord(new ConsumerRecord<>("event", 0, 0, "wrong", event));
                consumer.addRecord(new ConsumerRecord<>("event", 0, 1, "3", "{"));
                consumer.addRecord(new ConsumerRecord<>("event", 0, 2, "3", null));
                consumer.addRecord(new ConsumerRecord<>("event", 0, 3, "3", event));
            });
            var boundaries = KafkaReplay.restore(consumer, Set.of(partition),
                    new KafkaOfferUpdates(store, new OfferJson(validation.getValidator())));
            assertEquals("Dev NonDev", service.getOffer(null, null).events().getFirst().name());
            assertEquals(4L, boundaries.get(partition));
            assertEquals(null, consumer.committed(Set.of(partition)).get(partition));
        }
    }

    @Test
    void returnsTheCapturedEndWithoutCommittingEvenWhenTheFinalPollReadsANewerRecord() throws Exception {
        var partition = new TopicPartition("event", 0);
        var event = Files.readString(Path.of("fixtures/appendix-2-event.json"));
        var market = new Market("3way", "Winner", ACTIVE, List.of(new MarketOutcome("3way-1", "Home", ACTIVE)));
        var store = new InMemoryOfferStore(List.of(market), List.of());
        var service = new OfferService(store, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        try (var consumer = new MockConsumer<String, String>("earliest");
             var validation = Validation.buildDefaultValidatorFactory()) {
            consumer.updateBeginningOffsets(Map.of(partition, 0L));
            consumer.updateEndOffsets(Map.of(partition, 1L));
            consumer.schedulePollTask(() -> {
                consumer.updateEndOffsets(Map.of(partition, 2L));
                consumer.addRecord(new ConsumerRecord<>("event", 0, 0, "3", event));
                consumer.addRecord(new ConsumerRecord<>("event", 0, 1, "3", event.replace("Dev NonDev", "Later")));
            });
            consumer.schedulePollTask(() -> fail("Replay polled beyond its captured end"));

            var boundaries = KafkaReplay.restore(consumer, Set.of(partition),
                    new KafkaOfferUpdates(store, new OfferJson(validation.getValidator())));

            assertEquals("Dev NonDev", service.getOffer(null, null).events().getFirst().name());
            assertEquals(2L, consumer.position(partition));
            assertEquals(1L, boundaries.get(partition));
            assertEquals(null, consumer.committed(Set.of(partition)).get(partition));
        }
    }
}
