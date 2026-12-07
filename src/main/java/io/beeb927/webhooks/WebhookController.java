package io.beeb927.webhooks;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/events")
class WebhookController {
    private final DeliveryStore store;
    private final ObjectMapper mapper;

    WebhookController(DeliveryStore store, ObjectMapper mapper) {
        this.store = store;
        this.mapper = mapper;
    }

    @PostMapping(consumes = "application/json")
    ResponseEntity<AcceptedEvent> submit(@RequestBody JsonNode event,
            @RequestHeader(value = "Idempotency-Key", required = false) String key) throws JsonProcessingException {
        if (event == null || !event.isObject()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Expected a JSON object");
        }
        if (key != null && (key.isBlank() || key.length() > 128)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Idempotency-Key must contain 1–128 characters");
        }
        String body = event.toString();
        if (body.getBytes(StandardCharsets.UTF_8).length > 64 * 1024) {
            throw new ResponseStatusException(HttpStatus.PAYLOAD_TOO_LARGE, "Event exceeds 64 KiB");
        }

        UUID id = UUID.randomUUID();
        try {
            store.insert(id, key, body);
        } catch (DuplicateKeyException exception) {
            if (key == null) {
                throw exception;
            }
            var existing = store.byKey(key);
            if (!event.equals(mapper.readTree(existing.payload()))) {
                throw new ResponseStatusException(HttpStatus.CONFLICT, "Key already used for a different event");
            }
            id = existing.id();
        }
        return ResponseEntity.accepted().location(URI.create("/events/" + id)).body(new AcceptedEvent(id));
    }

    @GetMapping("/{id}")
    @Transactional(readOnly = true, isolation = org.springframework.transaction.annotation.Isolation.REPEATABLE_READ)
    DeliveryView status(@PathVariable UUID id) {
        var delivery = requireDelivery(id);
        return new DeliveryView(id, delivery.status(), delivery.cycle(), store.history(id));
    }

    @PostMapping("/{id}/replay")
    ResponseEntity<AcceptedEvent> replay(@PathVariable UUID id) {
        requireDelivery(id);
        if (!store.replay(id)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Only failed deliveries can be replayed");
        }
        return ResponseEntity.accepted().location(URI.create("/events/" + id)).body(new AcceptedEvent(id));
    }

    private DeliveryStore.Delivery requireDelivery(UUID id) {
        var delivery = store.byId(id, false);
        if (delivery == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Delivery not found");
        }
        return delivery;
    }

    record AcceptedEvent(UUID deliveryId) {}
    record DeliveryView(UUID deliveryId, DeliveryStore.Status status, int cycle, List<DeliveryStore.Attempt> attempts) {}
}
