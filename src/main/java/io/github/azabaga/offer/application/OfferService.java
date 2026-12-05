package io.github.azabaga.offer.application;

import io.github.azabaga.offer.domain.Event;
import io.github.azabaga.offer.domain.EventMarket;
import io.github.azabaga.offer.domain.EventMarketOutcome;
import io.github.azabaga.offer.domain.Market;
import io.github.azabaga.offer.domain.MarketOutcome;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static io.github.azabaga.offer.domain.Status.ACTIVE;
import static java.time.ZoneOffset.UTC;

@Service
public final class OfferService {
    private final InMemoryOfferStore store;
    private final Clock clock;

    public OfferService(InMemoryOfferStore store, Clock clock) {
        this.store = store;
        this.clock = clock;
    }

    public Offer getOffer(LocalDate from, LocalDate to) {
        var snapshot = store.snapshot();
        Instant now = clock.instant();

        Map<String, Map<String, MarketOutcome>> activeOutcomes = new HashMap<>();
        Map<String, Map<String, MarketOutcome>> usedOutcomes = new TreeMap<>();
        List<Offer.VisibleEvent> events = new ArrayList<>();
        for (Event event : snapshot.events()) {
            LocalDate eventDate = event.startsAt().atOffset(UTC).toLocalDate();
            if (event.status() != ACTIVE || event.hasStarted(now)
                    || (from != null && eventDate.isBefore(from))
                    || (to != null && eventDate.isAfter(to))) {
                continue;
            }

            List<Offer.VisibleMarket> markets = new ArrayList<>();
            for (EventMarket eventMarket : event.markets()) {
                Market market = snapshot.markets().get(eventMarket.marketId());
                if (eventMarket.status() != ACTIVE || market == null || market.status() != ACTIVE) {
                    continue;
                }
                var visible = projectMarket(eventMarket, activeOutcomes.computeIfAbsent(market.id(),
                        ignored -> indexActiveOutcomes(market)), usedOutcomes);
                if (!visible.outcomes().isEmpty()) {
                    markets.add(visible);
                }
            }
            if (!markets.isEmpty()) {
                markets.sort(Comparator.comparing(Offer.VisibleMarket::id));
                events.add(new Offer.VisibleEvent(event.id(), event.name(), event.startsAt(), markets));
            }
        }

        events.sort(Comparator.comparing(Offer.VisibleEvent::startsAt).thenComparing(Offer.VisibleEvent::id));
        List<Offer.MarketDefinition> marketDefinitions = new ArrayList<>();
        List<Offer.OutcomeDefinition> outcomeDefinitions = new ArrayList<>();
        for (var entry : usedOutcomes.entrySet()) {
            String marketId = entry.getKey();
            var outcomes = entry.getValue();
            Market market = snapshot.markets().get(marketId);

            var definition = new Offer.MarketDefinition(
                    marketId,
                    market.name(),
                    List.copyOf(outcomes.keySet())
            );
            marketDefinitions.add(definition);

            for (MarketOutcome outcome : outcomes.values()) {
                outcomeDefinitions.add(new Offer.OutcomeDefinition(
                        marketId,
                        outcome.id(),
                        outcome.name()
                ));
            }
        }
        return new Offer(List.copyOf(events), List.copyOf(marketDefinitions), List.copyOf(outcomeDefinitions));
    }

    private static Map<String, MarketOutcome> indexActiveOutcomes(Market market) {
        Map<String, MarketOutcome> activeOutcomes = new HashMap<>();
        for (MarketOutcome outcome : market.outcomes()) {
            if (outcome.status() == ACTIVE) {
                activeOutcomes.put(outcome.id(), outcome);
            }
        }
        return activeOutcomes;
    }

    private static Offer.VisibleMarket projectMarket(
            EventMarket eventMarket,
            Map<String, MarketOutcome> activeOutcomes,
            Map<String, Map<String, MarketOutcome>> usedOutcomes
    ) {
        List<Offer.VisibleOutcome> outcomes = new ArrayList<>();
        for (EventMarketOutcome eventOutcome : eventMarket.outcomes()) {
            MarketOutcome outcome = activeOutcomes.get(eventOutcome.outcomeId());
            if (eventOutcome.status() != ACTIVE || outcome == null) {
                continue;
            }

            outcomes.add(new Offer.VisibleOutcome(
                    eventOutcome.id(),
                    outcome.id(),
                    eventOutcome.odds()
            ));

            String marketId = eventMarket.marketId();
            Map<String, MarketOutcome> usedForMarket = usedOutcomes.computeIfAbsent(marketId, k -> new TreeMap<>());
            usedForMarket.put(outcome.id(), outcome);
        }
        outcomes.sort(Comparator.comparing(Offer.VisibleOutcome::id));
        return new Offer.VisibleMarket(eventMarket.id(), eventMarket.marketId(), List.copyOf(outcomes));
    }
}
