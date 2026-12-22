package dev.fabianmora.predictions.api;

import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.util.LinkedHashMap;
import java.util.Map;

/** One parcel delivery to score. Ranges match worker/predictor/features.py. */
public record PredictionRequest(
        @NotNull @DecimalMin("0.1") @DecimalMax("500") Double distanceKm,
        @NotNull @DecimalMin("0.01") @DecimalMax("70") Double weightKg,
        @NotNull @Min(0) @Max(23) Integer hour,
        @NotNull @Min(0) @Max(6) Integer dayOfWeek,
        @NotNull @DecimalMin("0") @DecimalMax("1") Double carrierLoad,
        @NotNull @Pattern(regexp = "clear|rain|storm") String weather) {

    /** Feature map with the snake_case names the model was trained on. */
    public Map<String, Object> toFeatures() {
        Map<String, Object> f = new LinkedHashMap<>();
        f.put("distance_km", distanceKm);
        f.put("weight_kg", weightKg);
        f.put("hour", hour);
        f.put("day_of_week", dayOfWeek);
        f.put("carrier_load", carrierLoad);
        f.put("weather", weather);
        return Map.copyOf(f);
    }
}
