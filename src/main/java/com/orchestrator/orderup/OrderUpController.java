package com.orchestrator.orderup;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.orchestrator.api.dto.SubmitJobRequest;
import com.orchestrator.config.OrchestratorProperties;
import com.orchestrator.service.JobService;

import jakarta.validation.Valid;

/**
 * The "Order Up!" kitchen API: the same engine as /jobs, kitchen vocabulary. Everything here
 * delegates to {@link JobService} — no orchestration logic lives in this package.
 *
 * <p>/jobs remains the canonical technical API (tests, k6, and docs use it); this is the
 * demo-facing alias, plus the listing endpoint the kanban board polls.
 */
@RestController
@RequestMapping("/orders")
public class OrderUpController {

    private static final List<String> DEMO_DISHES = List.of(
            "Margherita Pizza", "Pad Thai", "Butter Chicken", "Ramen Bowl", "Fish & Chips",
            "Tacos al Pastor", "Mushroom Risotto", "Falafel Wrap", "Biryani", "Pho");

    private final JobService jobService;
    private final OrderQueryService orderQueryService;
    private final OrchestratorProperties properties;
    private final ObjectMapper objectMapper;

    public OrderUpController(JobService jobService,
                             OrderQueryService orderQueryService,
                             OrchestratorProperties properties,
                             ObjectMapper objectMapper) {
        this.jobService = jobService;
        this.orderQueryService = orderQueryService;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    /** Same contract as POST /jobs, kitchen-flavoured response. */
    @PostMapping
    public ResponseEntity<OrderResponse> placeOrder(@Valid @RequestBody SubmitJobRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(OrderResponse.from(jobService.submit(request)));
    }

    /**
     * Demo convenience for the board's buttons: picks a dish name and builds the targetService
     * from the configured mock downstream, so the browser never needs to know network-internal
     * URLs. Flavours: normal | slow (4s cook) | problem (fails, gets remade, then sent back).
     */
    @PostMapping("/demo")
    public ResponseEntity<OrderResponse> placeDemoOrder(@RequestBody(required = false) Map<String, String> body) {
        String flavor = body == null ? "normal" : body.getOrDefault("flavor", "normal");
        String base = properties.downstream().defaultUrl();
        String target = switch (flavor) {
            case "problem" -> base + "?mode=fail";
            case "slow" -> base + "?delayMs=4000";
            default -> base;
        };
        String dish = DEMO_DISHES.get(ThreadLocalRandom.current().nextInt(DEMO_DISHES.size()));
        SubmitJobRequest request = new SubmitJobRequest(
                dish,
                objectMapper.createObjectNode().put("flavor", flavor),
                target);
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(OrderResponse.from(jobService.submit(request)));
    }

    @GetMapping("/{id}")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable String id) {
        return jobService.find(id)
                .map(job -> ResponseEntity.ok(OrderResponse.from(job)))
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    /** The board's poll target: recent orders, newest first. */
    @GetMapping
    public List<OrderResponse> listOrders() {
        return orderQueryService.recentJobs().stream()
                .map(job -> OrderResponse.from(job, objectMapper))
                .toList();
    }
}
