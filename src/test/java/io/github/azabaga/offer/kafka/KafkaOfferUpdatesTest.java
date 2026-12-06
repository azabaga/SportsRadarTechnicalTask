package io.github.azabaga.offer.kafka;

import io.github.azabaga.offer.application.InMemoryOfferStore;
import io.github.azabaga.offer.application.OfferService;
import io.github.azabaga.offer.json.OfferJson;
import jakarta.validation.Validation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KafkaOfferUpdatesTest {
    @Test
    void skipsInvalidRecordsAndContinuesWithValidMarketAndEventUpdates() throws Exception {
        var store = new InMemoryOfferStore(List.of(), List.of());
        var service = new OfferService(store, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));
        try (var validation = Validation.buildDefaultValidatorFactory()) {
            var updates = new KafkaOfferUpdates(store, new OfferJson(validation.getValidator()));
            String event = Files.readString(Path.of("fixtures/appendix-2-event.json"));
            updates.updateEvent(new ConsumerRecord<>("event", 0, 0, "wrong", event));
            updates.updateEvent(new ConsumerRecord<>("event", 0, 1, "3", "{"));
            updates.updateEvent(new ConsumerRecord<>("event", 0, 2, "3", null));
            updates.updateMarket(new ConsumerRecord<>("market", 0, 0, "3way", "{"));
            updates.updateMarket(new ConsumerRecord<>("market", 0, 1, "3way", null));
            assertEquals(0, service.getOffer(null, null).events().size());
            updates.updateMarket(new ConsumerRecord<>("market", 0, 2, "3way", """
                    {"id":"3way","name":"Winner","status":1,"outcomes":[
                      {"id":"3way-1","name":"Home","status":1}]}
                    """));
            updates.updateEvent(new ConsumerRecord<>("event", 0, 3, "3", event));
            assertEquals("Dev NonDev", service.getOffer(null, null).events().getFirst().name());
        }
    }
}
