package dev.fabianmora.predictions.store;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.fabianmora.predictions.core.Prediction;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class PredictionRepository {
    private static final TypeReference<Map<String, Object>> MAP = new TypeReference<>() {};
    private static final String COLUMNS = "id, status, features, result, error, attempts, created_at, completed_at";

    private final JdbcTemplate jdbc;
    private final ObjectMapper json;
    private final RowMapper<Prediction> mapper;

    public PredictionRepository(JdbcTemplate jdbc, ObjectMapper json) {
        this.jdbc = jdbc;
        this.json = json;
        this.mapper = this::map;
    }

    /**
     * Inserts a QUEUED job. With an idempotency key, a concurrent or repeated insert
     * of the same key does nothing and returns false.
     */
    public boolean insert(UUID id, String idempotencyKey, Map<String, Object> features) {
        int rows = jdbc.update(
                "INSERT INTO predictions (id, idempotency_key, status, features) VALUES (?, ?, 'QUEUED', ?::jsonb) "
                        + "ON CONFLICT (idempotency_key) DO NOTHING",
                id, idempotencyKey, toJson(features));
        return rows == 1;
    }

    public Optional<Prediction> findById(UUID id) {
        return jdbc.query("SELECT " + COLUMNS + " FROM predictions WHERE id = ?", mapper, id).stream().findFirst();
    }

    public Optional<Prediction> findByIdempotencyKey(String key) {
        return jdbc.query("SELECT " + COLUMNS + " FROM predictions WHERE idempotency_key = ?", mapper, key)
                .stream().findFirst();
    }

    /** Jobs still QUEUED and untouched for longer than the cutoff; touches them so they are re-pushed once. */
    public List<UUID> claimStaleQueued(Instant olderThan, int limit) {
        return jdbc.queryForList(
                "UPDATE predictions SET updated_at = now() WHERE id IN ("
                        + "  SELECT id FROM predictions WHERE status = 'QUEUED' AND updated_at < ? "
                        + "  ORDER BY updated_at LIMIT ? FOR UPDATE SKIP LOCKED) RETURNING id",
                UUID.class, Timestamp.from(olderThan), limit);
    }

    private Prediction map(ResultSet rs, int row) throws SQLException {
        Timestamp completed = rs.getTimestamp("completed_at");
        return new Prediction(
                rs.getObject("id", UUID.class),
                Prediction.Status.valueOf(rs.getString("status")),
                fromJson(rs.getString("features")),
                fromJson(rs.getString("result")),
                rs.getString("error"),
                rs.getInt("attempts"),
                rs.getTimestamp("created_at").toInstant(),
                completed == null ? null : completed.toInstant());
    }

    private String toJson(Map<String, Object> value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("features are not serializable", e);
        }
    }

    private Map<String, Object> fromJson(String value) {
        if (value == null) {
            return null;
        }
        try {
            return json.readValue(value, MAP);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("corrupt JSON in predictions table", e);
        }
    }
}
