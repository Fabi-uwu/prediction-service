package dev.fabianmora.predictions.it;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.fabianmora.predictions.core.QueueMaintenance;
import dev.fabianmora.predictions.queue.JobQueue;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * Runs against a real PostgreSQL and Redis (CI starts them as service
 * containers). Set IT_DATABASE_URL (jdbc:postgresql://...) and IT_REDIS_URL.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIfEnvironmentVariable(named = "IT_DATABASE_URL", matches = ".+")
class GatewayIntegrationTest {
    private static final String BODY = """
            {"distance_km": 40, "weight_kg": 1.2, "hour": 17, "day_of_week": 2,
             "carrier_load": 0.7, "weather": "rain"}""";

    @DynamicPropertySource
    static void infra(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> System.getenv("IT_DATABASE_URL"));
        registry.add("spring.data.redis.url", () -> System.getenv().getOrDefault("IT_REDIS_URL", "redis://localhost:6379"));
        registry.add("predictions.maintenance-interval-ms", () -> "3600000");  // tests trigger it explicitly
        registry.add("predictions.stale-queued-after-ms", () -> "1000");
    }

    @LocalServerPort
    private int port;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private StringRedisTemplate redis;

    @Autowired
    private QueueMaintenance maintenance;

    @Autowired
    private ObjectMapper json;

    private final HttpClient http = HttpClient.newHttpClient();

    @BeforeEach
    void cleanState() {
        jdbc.update("TRUNCATE predictions");
        redis.getRequiredConnectionFactory().getConnection().serverCommands().flushDb();
    }

    private HttpResponse<String> post(String path, String key) throws Exception {
        var req = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(BODY));
        if (key != null) {
            req.header("Idempotency-Key", key);
        }
        return http.send(req.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void submit_persistsRowAndEnqueuesId() throws Exception {
        var resp = post("/v1/predictions", null);
        String id = json.readTree(resp.body()).get("id").asText();

        assertThat(resp.statusCode()).isEqualTo(202);
        assertThat(jdbc.queryForObject("SELECT status FROM predictions WHERE id = ?::uuid", String.class, id))
                .isEqualTo("QUEUED");
        assertThat(redis.opsForList().range(JobQueue.JOBS, 0, -1)).containsExactly(id);
    }

    @Test
    void concurrentRequestsWithSameKey_createExactlyOneJob() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(16);
        List<Callable<HttpResponse<String>>> calls = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            calls.add(() -> post("/v1/predictions", "order-7"));
        }
        List<String> ids = new ArrayList<>();
        for (Future<HttpResponse<String>> f : pool.invokeAll(calls)) {
            assertThat(f.get().statusCode()).isIn(200, 202);
            ids.add(json.readTree(f.get().body()).get("id").asText());
        }
        pool.shutdown();

        assertThat(ids).allMatch(ids.get(0)::equals);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM predictions", Integer.class)).isEqualTo(1);
        assertThat(redis.opsForList().size(JobQueue.JOBS)).isEqualTo(1);
    }

    @Test
    void jobsHeldByDeadWorker_areRequeued_liveWorkerIsLeftAlone() throws Exception {
        post("/v1/predictions", null);
        post("/v1/predictions", null);
        // Two workers claim one job each; only "alive" keeps a heartbeat.
        redis.opsForList().rightPopAndLeftPush(JobQueue.JOBS, "processing:dead");
        redis.opsForList().rightPopAndLeftPush(JobQueue.JOBS, "processing:alive");
        redis.opsForValue().set("heartbeat:alive", "1");

        maintenance.run();

        assertThat(redis.opsForList().size(JobQueue.JOBS)).isEqualTo(1);
        assertThat(redis.opsForList().size("processing:dead")).isZero();
        assertThat(redis.opsForList().size("processing:alive")).isEqualTo(1);
    }

    @Test
    void jobsWhosePushWasLost_arePushedAgainBySweeper() throws Exception {
        String id = json.readTree(post("/v1/predictions", null).body()).get("id").asText();
        redis.delete(JobQueue.JOBS);  // simulate Redis losing the queue
        jdbc.update("UPDATE predictions SET updated_at = now() - interval '1 minute'");

        maintenance.run();

        assertThat(redis.opsForList().range(JobQueue.JOBS, 0, -1)).containsExactly(id);
        maintenance.run();  // touched rows are not pushed twice in a row
        assertThat(redis.opsForList().size(JobQueue.JOBS)).isEqualTo(1);
    }

    @Test
    void sweeper_doesNotDuplicateJobsThatAreMerelyWaitingInTheQueue() throws Exception {
        post("/v1/predictions", null);
        jdbc.update("UPDATE predictions SET updated_at = now() - interval '1 minute'");  // long backlog

        maintenance.run();

        assertThat(redis.opsForList().size(JobQueue.JOBS)).isEqualTo(1);
    }

    @Test
    void longPoll_returnsAsSoonAsAWorkerPublishesCompletion() throws Exception {
        String id = json.readTree(post("/v1/predictions", null).body()).get("id").asText();
        // Plays the worker: commit the result, then publish, like predictor/worker.py.
        Thread worker = new Thread(() -> {
            try {
                Thread.sleep(300);
                jdbc.update("UPDATE predictions SET status = 'DONE', result = '{\"late\": false}'::jsonb, "
                        + "completed_at = now() WHERE id = ?::uuid", id);
                redis.convertAndSend(JobQueue.DONE_CHANNEL, id);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        worker.start();

        long start = System.nanoTime();
        var resp = get("/v1/predictions/" + id + "?waitMs=5000");
        long elapsedMs = (System.nanoTime() - start) / 1_000_000;
        worker.join();

        JsonNode body = json.readTree(resp.body());
        assertThat(body.get("status").asText()).isEqualTo("DONE");
        assertThat(elapsedMs).isBetween(250L, 3000L);
    }

    @Test
    void get_unknownId_is404() throws Exception {
        assertThat(get("/v1/predictions/" + UUID.randomUUID()).statusCode()).isEqualTo(404);
    }
}
