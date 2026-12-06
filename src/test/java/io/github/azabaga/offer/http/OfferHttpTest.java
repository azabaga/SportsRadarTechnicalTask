package io.github.azabaga.offer.http;

import io.github.azabaga.offer.OfferApplication;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OfferHttpTest {
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static ServletWebServerApplicationContext context;
    private static HttpClient client;

    @BeforeAll
    static void startServer() {
        context = (ServletWebServerApplicationContext) new SpringApplicationBuilder(OfferApplication.class)
                .initializers(application -> ((GenericApplicationContext) application).registerBean(
                        "fixedClock", Clock.class,
                        () -> Clock.fixed(Instant.parse("2030-06-01T20:00:00Z"), ZoneOffset.UTC),
                        definition -> definition.setPrimary(true)))
                .run("--server.address=127.0.0.1", "--server.port=0",
                        "--spring.main.banner-mode=off", "--logging.level.root=WARN");
        client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    }

    @AfterAll
    static void stopServer() {
        if (client != null) {
            client.close();
        }
        if (context != null) {
            context.close();
        }
    }

    @Test
    void returnsTheVisibleAppendixOfferWithSeparateDefinitions() throws Exception {
        var response = get("?from=2032-05-01&to=2032-05-01");
        assertEquals(200, response.statusCode());
        assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/json"));
        assertEquals(JSON.readTree("""
                {
                  "events": [{
                    "id": "1",
                    "name": "Real Barcelona",
                    "startsAt": "2032-05-01T20:00:00Z",
                    "markets": [{
                      "id": "1-1",
                      "marketId": "3way",
                      "outcomes": [{"id": "1-1-1", "outcomeId": "3way-1", "odds": 1.5513}]
                    }]
                  }],
                  "markets": [{"id": "3way", "name": "3 way", "outcomeIds": ["3way-1"]}],
                  "marketOutcomes": [{"marketId": "3way", "id": "3way-1", "name": "1"}]
                }
                """), JSON.readTree(response.body()));
        var unfiltered = get("");
        assertEquals(200, unfiltered.statusCode());
        assertEquals(JSON.readTree(response.body()), JSON.readTree(unfiltered.body()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"?to=2032-04-30", "?from=2032-05-02"})
    void returnsEmptyArraysWhenEitherDateBoundExcludesTheOnlyUpcomingEvent(String query) throws Exception {
        var response = get(query);
        assertEquals(200, response.statusCode());
        assertEquals(JSON.readTree("""
                {"events":[],"markets":[],"marketOutcomes":[]}
                """), JSON.readTree(response.body()));
    }

    @ParameterizedTest
    @CsvSource(value = {
            "from=tomorrow|Failed to convert 'from'",
            "to=2032-02-30|Failed to convert 'to'",
            "from=2032-05-02&to=2032-05-01|must be on or before"
    }, delimiter = '|')
    void rejectsInvalidDateFiltersWithAProblemDetail(String query, String expectedDetail) throws Exception {
        var response = get("?" + query);
        assertEquals(400, response.statusCode());
        assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
        assertTrue(JSON.readTree(response.body()).path("detail").asString().contains(expectedDetail), response::body);
    }

    @Test
    void acceptsEmptyOptionalDateFilter() throws Exception {
        assertEquals(200, get("?from=").statusCode());
    }

    @Test
    void servesStaticOpenApiAndSwaggerUi() throws Exception {
        String base = "http://127.0.0.1:" + context.getWebServer().getPort();
        var response = client.send(HttpRequest.newBuilder(URI.create(base + "/openapi.yml")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        var spec = JSON.readTree(JSON.writeValueAsString(new org.yaml.snakeyaml.Yaml().load(response.body())));
        var operation = spec.path("paths").path("/offer").path("get");
        assertEquals(2, operation.path("parameters").size());
        assertTrue(operation.path("responses").has("400"));
        assertTrue(spec.path("paths").path("/health/ready").path("get").path("responses").has("503"));
        assertTrue(spec.path("components").path("schemas").has("Offer"));
        var ui = client.send(HttpRequest.newBuilder(URI.create(base + "/swagger-ui.html")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, ui.statusCode());
        assertTrue(ui.body().contains("Swagger UI"));
        assertTrue(ui.body().contains("/openapi.yml"));
        for (String asset : java.util.List.of("swagger-ui.css", "swagger-ui-bundle.js", "swagger-ui-standalone-preset.js")) {
            var resource = client.send(HttpRequest.newBuilder(URI.create(base + "/webjars/swagger-ui/5.35.1/" + asset))
                    .GET().build(), HttpResponse.BodyHandlers.ofString());
            assertEquals(200, resource.statusCode(), asset);
        }

    }

    private static HttpResponse<String> get(String query) throws Exception {
        var request = HttpRequest.newBuilder(URI.create(
                        "http://127.0.0.1:" + context.getWebServer().getPort() + "/offer" + query))
                .timeout(Duration.ofSeconds(5)).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
