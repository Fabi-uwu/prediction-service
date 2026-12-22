package dev.fabianmora.predictions.api;

import dev.fabianmora.predictions.core.Prediction;
import dev.fabianmora.predictions.core.PredictionService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * POST /v1/predictions        queue a prediction (202, or 200 if waitMs and it finished in time)
 * GET  /v1/predictions/{id}   read a prediction (optionally long-poll with waitMs)
 */
@RestController
@RequestMapping("/v1/predictions")
@Validated
public class PredictionController {
    private final PredictionService service;

    public PredictionController(PredictionService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<Prediction> submit(
            @Valid @RequestBody PredictionRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false)
                    @Pattern(regexp = "[A-Za-z0-9._:-]{1,128}", message = "must be 1-128 of [A-Za-z0-9._:-]")
                    String idempotencyKey,
            @RequestParam(defaultValue = "0") long waitMs) {
        var submission = service.submit(request.toFeatures(), idempotencyKey, service.clampWait(waitMs));
        Prediction p = submission.prediction();
        HttpStatus status = p.status().isFinal() || !submission.created() ? HttpStatus.OK : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status).location(URI.create("/v1/predictions/" + p.id())).body(p);
    }

    @GetMapping("/{id}")
    public ResponseEntity<Prediction> get(@PathVariable UUID id, @RequestParam(defaultValue = "0") long waitMs) {
        return service.getAndWait(id, service.clampWait(waitMs))
                .map(ResponseEntity::ok)
                .orElseThrow(() -> new NotFoundException("prediction " + id + " not found"));
    }
}
