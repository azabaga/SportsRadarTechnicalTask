package io.github.azabaga.offer.http;

import io.github.azabaga.offer.application.Offer;
import io.github.azabaga.offer.application.OfferService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import org.springframework.http.ProblemDetail;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.time.LocalDate;

@RestController
public final class OfferController {
    private final OfferService service;

    public OfferController(OfferService service) {
        this.service = service;
    }

    @Operation(summary = "Get active upcoming events",
            description = "from/to are inclusive UTC dates. Events remain eligible at their exact start instant. "
                    + "No matches returns three empty arrays.")
    @ApiResponse(responseCode = "200", description = "Current offer")
    @ApiResponse(responseCode = "400", description = "Invalid date or from is after to",
            content = @Content(mediaType = "application/problem+json",
                    schema = @Schema(implementation = ProblemDetail.class)))
    @GetMapping(path = "/offer", produces = MediaType.APPLICATION_JSON_VALUE)
    public Offer getOffer(
            @RequestParam(required = false) LocalDate from,
            @RequestParam(required = false) LocalDate to) {
        if (from != null && to != null && from.isAfter(to)) {
            throw badRequest("'from' must be on or before 'to'");
        }
        return service.getOffer(from, to);
    }

    private static ResponseStatusException badRequest(String detail) {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, detail);
    }
}
