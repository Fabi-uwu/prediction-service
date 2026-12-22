package dev.fabianmora.predictions.api;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import dev.fabianmora.predictions.core.IdempotencyConflictException;
import dev.fabianmora.predictions.core.Prediction;
import dev.fabianmora.predictions.core.PredictionService;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(PredictionController.class)
class PredictionControllerTest {
    private static final String VALID = """
            {"distance_km": 12.5, "weight_kg": 2, "hour": 9, "day_of_week": 1,
             "carrier_load": 0.4, "weather": "clear"}""";

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private PredictionService service;

    @BeforeEach
    void clampWaitPassesThrough() {
        when(service.clampWait(anyLong())).thenAnswer(inv -> Duration.ofMillis(inv.getArgument(0, Long.class)));
    }

    private static Prediction prediction(Prediction.Status status) {
        Map<String, Object> result = status == Prediction.Status.DONE
                ? Map.of("late", true, "late_probability", 0.81, "model_version", "abc")
                : null;
        return new Prediction(UUID.randomUUID(), status, Map.of("hour", 9), result, null, 1, Instant.now(), null);
    }

    @Test
    @DisplayName("a new job is accepted with 202 and a Location header")
    void submit_newJob_returns202() throws Exception {
        Prediction p = prediction(Prediction.Status.QUEUED);
        when(service.submit(any(), isNull(), eq(Duration.ZERO)))
                .thenReturn(new PredictionService.Submission(p, true));

        mvc.perform(post("/v1/predictions").contentType(MediaType.APPLICATION_JSON).content(VALID))
                .andExpect(status().isAccepted())
                .andExpect(header().string("Location", "/v1/predictions/" + p.id()))
                .andExpect(jsonPath("$.status").value("QUEUED"))
                .andExpect(jsonPath("$.result").doesNotExist());
    }

    @Test
    @DisplayName("waitMs returns 200 with the result when the job finishes in time")
    void submit_withWait_returnsResult() throws Exception {
        when(service.submit(any(), isNull(), eq(Duration.ofMillis(2000))))
                .thenReturn(new PredictionService.Submission(prediction(Prediction.Status.DONE), true));

        mvc.perform(post("/v1/predictions?waitMs=2000").contentType(MediaType.APPLICATION_JSON).content(VALID))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result.late_probability").value(0.81));
    }

    @Test
    @DisplayName("every out-of-range field is reported, in snake_case")
    void submit_invalidFields_returns400() throws Exception {
        String body = """
                {"distance_km": 0, "weight_kg": 2, "hour": 24, "day_of_week": 1,
                 "carrier_load": 1.5, "weather": "snow"}""";
        mvc.perform(post("/v1/predictions").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error", containsString("distance_km")))
                .andExpect(jsonPath("$.error", containsString("hour")))
                .andExpect(jsonPath("$.error", containsString("carrier_load")))
                .andExpect(jsonPath("$.error", containsString("weather")));
        verify(service, never()).submit(any(), any(), any());
    }

    @Test
    void submit_missingField_returns400() throws Exception {
        mvc.perform(post("/v1/predictions").contentType(MediaType.APPLICATION_JSON).content("{\"hour\": 3}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error", containsString("weight_kg must not be null")));
    }

    @Test
    void submit_malformedJson_returns400() throws Exception {
        mvc.perform(post("/v1/predictions").contentType(MediaType.APPLICATION_JSON).content("{not json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.error").value("malformed JSON body"));
    }

    @Test
    void submit_badIdempotencyKey_returns400() throws Exception {
        mvc.perform(post("/v1/predictions").contentType(MediaType.APPLICATION_JSON).content(VALID)
                        .header("Idempotency-Key", "has spaces and $ymbols"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void submit_reusedKeyWithDifferentBody_returns409() throws Exception {
        when(service.submit(any(), eq("order-42"), any())).thenThrow(new IdempotencyConflictException("order-42"));
        mvc.perform(post("/v1/predictions").contentType(MediaType.APPLICATION_JSON).content(VALID)
                        .header("Idempotency-Key", "order-42"))
                .andExpect(status().isConflict());
    }

    @Test
    void submit_repeatedKey_returns200WithExistingJob() throws Exception {
        Prediction existing = prediction(Prediction.Status.QUEUED);
        when(service.submit(any(), eq("order-42"), any()))
                .thenReturn(new PredictionService.Submission(existing, false));
        mvc.perform(post("/v1/predictions").contentType(MediaType.APPLICATION_JSON).content(VALID)
                        .header("Idempotency-Key", "order-42"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(existing.id().toString()));
    }

    @Test
    void get_unknownId_returns404() throws Exception {
        when(service.getAndWait(any(), any())).thenReturn(Optional.empty());
        mvc.perform(get("/v1/predictions/" + UUID.randomUUID())).andExpect(status().isNotFound());
    }

    @Test
    void get_notAUuid_returns400() throws Exception {
        mvc.perform(get("/v1/predictions/42")).andExpect(status().isBadRequest());
    }

    @Test
    void unexpectedError_doesNotLeakDetails() throws Exception {
        when(service.getAndWait(any(), any())).thenThrow(new IllegalStateException("db password is hunter2"));
        mvc.perform(get("/v1/predictions/" + UUID.randomUUID()))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.error").value("internal error"));
    }

    @Test
    @DisplayName("framework errors keep their status instead of becoming 500")
    void wrongMethodAndUnknownRoute_keepTheirStatus() throws Exception {
        mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete("/v1/predictions"))
                .andExpect(status().isMethodNotAllowed());
        mvc.perform(get("/no/such/route")).andExpect(status().isNotFound());
        mvc.perform(post("/v1/predictions").contentType(MediaType.TEXT_PLAIN).content("hi"))
                .andExpect(status().isUnsupportedMediaType());
    }
}
