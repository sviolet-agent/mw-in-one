package io.mwone.plugins.eureka;

import java.util.Locale;
import java.util.Map;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Eureka Server REST API, served under {@code /eureka} on every configured Eureka port.
 * Mirrors the client-facing subset of eureka-server 2.0.6.
 */
@RestController
@RequestMapping("/eureka")
public class EurekaController {

    private static final MediaType JSON_UTF8 = MediaType.parseMediaType("application/json;charset=UTF-8");
    private static final MediaType XML_UTF8 = MediaType.parseMediaType("application/xml;charset=UTF-8");

    private final EurekaRegistry registry;

    public EurekaController(EurekaRegistry registry) {
        this.registry = registry;
    }

    @GetMapping({"/apps", "/apps/"})
    public ResponseEntity<String> fullRegistry(
            @RequestHeader(value = "Accept", required = false) String accept,
            @RequestHeader(value = "X-Eureka-Accept", required = false) String eurekaAccept,
            @RequestParam(value = "regions", required = false) String regions) {
        return applications(registry.fullRegistry(), accept);
    }

    @GetMapping("/apps/delta")
    public ResponseEntity<String> delta(
            @RequestHeader(value = "Accept", required = false) String accept,
            @RequestHeader(value = "X-Eureka-Accept", required = false) String eurekaAccept,
            @RequestParam(value = "regions", required = false) String regions) {
        return applications(registry.delta(), accept);
    }

    @GetMapping("/apps/{appName}")
    public ResponseEntity<String> application(@PathVariable String appName,
            @RequestHeader(value = "Accept", required = false) String accept) {
        EurekaRegistry.ApplicationSnapshot app = registry.application(appName);
        if (app == null) {
            return ResponseEntity.status(404).build();
        }
        return respond(accept, EurekaCodec.json(app), EurekaCodec.xml(app));
    }

    @GetMapping("/apps/{appName}/{id}")
    public ResponseEntity<String> instance(@PathVariable String appName, @PathVariable String id,
            @RequestHeader(value = "Accept", required = false) String accept) {
        EurekaInstance instance = registry.instance(appName, id);
        if (instance == null) {
            return ResponseEntity.status(404).build();
        }
        return respond(accept, EurekaCodec.json(instance), EurekaCodec.xml(instance));
    }

    @GetMapping("/instances/{id}")
    public ResponseEntity<String> instanceById(@PathVariable String id,
            @RequestHeader(value = "Accept", required = false) String accept) {
        EurekaInstance instance = registry.instanceById(id);
        if (instance == null) {
            return ResponseEntity.status(404).build();
        }
        return respond(accept, EurekaCodec.json(instance), EurekaCodec.xml(instance));
    }

    @GetMapping("/vips/{vipAddress}")
    public ResponseEntity<String> vip(@PathVariable String vipAddress,
            @RequestHeader(value = "Accept", required = false) String accept) {
        return applications(registry.vipRegistry(vipAddress, false), accept);
    }

    @GetMapping("/svips/{secureVipAddress}")
    public ResponseEntity<String> secureVip(@PathVariable String secureVipAddress,
            @RequestHeader(value = "Accept", required = false) String accept) {
        return applications(registry.vipRegistry(secureVipAddress, true), accept);
    }

    @PostMapping("/apps/{appName}")
    public ResponseEntity<String> register(@PathVariable String appName,
            @RequestHeader(value = "Content-Type", required = false) String contentType,
            @RequestBody(required = false) String body) {
        if (body == null || body.isBlank()) {
            return text(400, "Empty request body");
        }
        boolean xml = contentType != null && contentType.toLowerCase(Locale.ROOT).contains("xml");
        EurekaInstance instance;
        try {
            instance = EurekaCodec.parse(body, xml);
            EurekaCodec.validateForRegistration(instance);
        } catch (IllegalArgumentException e) {
            return text(400, e.getMessage());
        }
        if (!appName.equalsIgnoreCase(instance.app)) {
            return text(400, "Mismatched appName, expecting " + appName.toUpperCase(Locale.ROOT)
                    + " but was " + instance.app);
        }
        registry.register(instance);
        return ResponseEntity.noContent().build();
    }

    @PutMapping("/apps/{appName}/{id}")
    public ResponseEntity<Void> renew(@PathVariable String appName, @PathVariable String id,
            @RequestParam(value = "status", required = false) String status,
            @RequestParam(value = "lastDirtyTimestamp", required = false) String lastDirtyTimestamp,
            @RequestParam(value = "overriddenstatus", required = false) String overriddenStatus) {
        int code = registry.renew(appName, id, lastDirtyTimestamp);
        return ResponseEntity.status(code).build();
    }

    @PutMapping("/apps/{appName}/{id}/status")
    public ResponseEntity<String> statusUpdate(@PathVariable String appName, @PathVariable String id,
            @RequestParam(value = "value", required = false) String value,
            @RequestParam(value = "lastDirtyTimestamp", required = false) String lastDirtyTimestamp) {
        int code = registry.statusUpdate(appName, id, value, lastDirtyTimestamp);
        return code == 200 ? ResponseEntity.ok().build() : text(code, code == 404 ? "Instance not found" : "Invalid status");
    }

    @DeleteMapping("/apps/{appName}/{id}/status")
    public ResponseEntity<String> deleteStatusOverride(@PathVariable String appName, @PathVariable String id,
            @RequestParam(value = "value", required = false) String value,
            @RequestParam(value = "lastDirtyTimestamp", required = false) String lastDirtyTimestamp) {
        int code = registry.deleteStatusOverride(appName, id, value, lastDirtyTimestamp);
        return code == 200 ? ResponseEntity.ok().build() : text(code, code == 404 ? "Instance not found" : "Invalid status");
    }

    @PutMapping("/apps/{appName}/{id}/metadata")
    public ResponseEntity<String> updateMetadata(@PathVariable String appName, @PathVariable String id,
            @RequestParam Map<String, String> entries) {
        int code = registry.updateMetadata(appName, id, entries);
        return code == 200 ? ResponseEntity.ok().build() : text(404, "Instance not found");
    }

    @DeleteMapping("/apps/{appName}/{id}")
    public ResponseEntity<String> cancel(@PathVariable String appName, @PathVariable String id) {
        int code = registry.cancel(appName, id);
        return code == 200 ? ResponseEntity.ok().build() : text(404, "Instance not found");
    }

    private ResponseEntity<String> applications(EurekaRegistry.ApplicationsSnapshot snapshot, String accept) {
        return respond(accept, EurekaCodec.json(snapshot), EurekaCodec.xml(snapshot));
    }

    private static ResponseEntity<String> respond(String accept, String json, String xml) {
        if (EurekaCodec.wantsJson(accept)) {
            return ResponseEntity.ok().contentType(JSON_UTF8).body(json);
        }
        return ResponseEntity.ok().contentType(XML_UTF8).body(xml);
    }

    private static ResponseEntity<String> text(int status, String message) {
        return ResponseEntity.status(status).contentType(MediaType.TEXT_PLAIN).body(message);
    }
}
