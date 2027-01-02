package io.mwone.core.web;

import io.mwone.core.config.SimProperties;
import jakarta.servlet.http.HttpServletRequest;
import java.util.Map;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RestController;

/**
 * Index server APIs: overview JSON, AI manifest JSON and plain-text llms.txt.
 * Only reachable on the index connector (data-plane ports are restricted by
 * {@link PortAccessFilter}).
 */
@RestController
public class IndexApiController {

    private final InfoService infoService;
    private final SimProperties properties;

    public IndexApiController(InfoService infoService, SimProperties properties) {
        this.infoService = infoService;
        this.properties = properties;
    }

    @org.springframework.web.bind.annotation.GetMapping(value = "/api/overview",
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> overview(HttpServletRequest request) {
        String host = AddressResolver.resolveHost(request, properties);
        return withHeaders(ResponseEntity.ok())
                .body(infoService.overview(host, request.getLocalPort()));
    }

    @org.springframework.web.bind.annotation.GetMapping(value = "/api/manifest",
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> manifest(HttpServletRequest request) {
        String host = AddressResolver.resolveHost(request, properties);
        return withHeaders(ResponseEntity.ok())
                .body(infoService.manifest(host, request.getLocalPort()));
    }

    @org.springframework.web.bind.annotation.GetMapping(value = "/api/openapi.json",
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> openapi(HttpServletRequest request) {
        String host = AddressResolver.resolveHost(request, properties);
        return withHeaders(ResponseEntity.ok())
                .body(infoService.openApi(host, request.getLocalPort()));
    }

    @org.springframework.web.bind.annotation.GetMapping(value = "/llms.txt",
            produces = "text/plain;charset=UTF-8")
    public ResponseEntity<String> llmsTxt(HttpServletRequest request) {
        String host = AddressResolver.resolveHost(request, properties);
        return withHeaders(ResponseEntity.ok())
                .contentType(MediaType.parseMediaType("text/plain;charset=UTF-8"))
                .body(infoService.llmsText(host, request.getLocalPort()));
    }

    private static ResponseEntity.BodyBuilder withHeaders(ResponseEntity.BodyBuilder builder) {
        return builder.cacheControl(CacheControl.noStore())
                .header("Vary", "Host, X-Forwarded-Host, Forwarded");
    }
}
