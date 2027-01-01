package io.mwone.plugins.eureka;

import java.io.StringReader;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.xml.parsers.DocumentBuilderFactory;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.InputSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * JSON and XML codec for the Eureka REST API.
 *
 * <p>JSON mirrors eureka-client's legacy {@code EurekaJacksonCodec}: root wrappers
 * ({@code applications}/{@code application}/{@code instance}) and escaped keys
 * ({@code versions__delta}, {@code apps__hashcode}). XML mirrors the XStream wire format
 * used by eureka-client 2.x (single-underscore keys, attributes for port enabled flags).
 */
final class EurekaCodec {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private EurekaCodec() {
    }

    static boolean wantsJson(String acceptHeader) {
        return acceptHeader != null && acceptHeader.toLowerCase(Locale.ROOT).contains("json");
    }

    // ------------------------------------------------------------------ serialization

    static String json(EurekaRegistry.ApplicationsSnapshot snapshot) {
        Map<String, Object> wrapper = new LinkedHashMap<>();
        Map<String, Object> applications = new LinkedHashMap<>();
        applications.put("versions__delta", String.valueOf(snapshot.version()));
        applications.put("apps__hashcode", snapshot.appsHashCode());
        List<Map<String, Object>> apps = new ArrayList<>();
        for (EurekaRegistry.ApplicationSnapshot app : snapshot.applications()) {
            apps.add(applicationMap(app));
        }
        applications.put("application", apps);
        wrapper.put("applications", applications);
        return writeJson(wrapper);
    }

    static String json(EurekaRegistry.ApplicationSnapshot application) {
        Map<String, Object> wrapper = new LinkedHashMap<>();
        wrapper.put("application", applicationMap(application));
        return writeJson(wrapper);
    }

    static String json(EurekaInstance instance) {
        Map<String, Object> wrapper = new LinkedHashMap<>();
        wrapper.put("instance", instanceMap(instance));
        return writeJson(wrapper);
    }

    private static Map<String, Object> applicationMap(EurekaRegistry.ApplicationSnapshot application) {
        Map<String, Object> app = new LinkedHashMap<>();
        app.put("name", application.name());
        List<Map<String, Object>> instances = new ArrayList<>();
        for (EurekaInstance instance : application.instances()) {
            instances.add(instanceMap(instance));
        }
        app.put("instance", instances);
        return app;
    }

    private static Map<String, Object> instanceMap(EurekaInstance i) {
        Map<String, Object> m = new LinkedHashMap<>();
        if (i.instanceId != null) {
            m.put("instanceId", i.instanceId);
        }
        m.put("hostName", i.hostName);
        m.put("app", i.app);
        m.put("ipAddr", i.ipAddr);
        if (i.sid != null && !"na".equals(i.sid) && !"unknown".equals(i.sid)) {
            m.put("sid", i.sid);
        }
        m.put("status", i.status);
        m.put("overriddenStatus", i.overriddenStatus);
        m.put("port", portMap(i.port, i.portEnabled));
        m.put("securePort", portMap(i.securePort, i.securePortEnabled));
        m.put("countryId", i.countryId);

        Map<String, Object> dataCenter = new LinkedHashMap<>();
        dataCenter.put("@class", dataCenterClass(i));
        dataCenter.put("name", i.dataCenterName);
        if (i.isAmazonDataCenter() && !i.dataCenterMetadata.isEmpty()) {
            dataCenter.put("metadata", new LinkedHashMap<>(i.dataCenterMetadata));
        }
        m.put("dataCenterInfo", dataCenter);

        EurekaInstance.LeaseInfo lease = i.leaseInfo;
        Map<String, Object> leaseInfo = new LinkedHashMap<>();
        leaseInfo.put("renewalIntervalInSecs", lease.renewalIntervalInSecs);
        leaseInfo.put("durationInSecs", lease.durationInSecs);
        leaseInfo.put("registrationTimestamp", lease.registrationTimestamp);
        leaseInfo.put("lastRenewalTimestamp", lease.lastRenewalTimestamp);
        leaseInfo.put("evictionTimestamp", lease.evictionTimestamp);
        leaseInfo.put("serviceUpTimestamp", lease.serviceUpTimestamp);
        m.put("leaseInfo", leaseInfo);

        m.put("metadata", i.metadata.isEmpty() ? new LinkedHashMap<>() : new LinkedHashMap<>(i.metadata));
        putIfNotNull(m, "appGroupName", i.appGroupName);
        putIfNotNull(m, "homePageUrl", i.homePageUrl);
        putIfNotNull(m, "statusPageUrl", i.statusPageUrl);
        putIfNotNull(m, "healthCheckUrl", i.healthCheckUrl);
        putIfNotNull(m, "secureHealthCheckUrl", i.secureHealthCheckUrl);
        putIfNotNull(m, "vipAddress", i.vipAddress);
        putIfNotNull(m, "secureVipAddress", i.secureVipAddress);
        m.put("isCoordinatingDiscoveryServer", i.isCoordinatingDiscoveryServer == null ? "false" : i.isCoordinatingDiscoveryServer);
        if (i.lastUpdatedTimestamp > 0) {
            m.put("lastUpdatedTimestamp", String.valueOf(i.lastUpdatedTimestamp));
        }
        if (i.lastDirtyTimestamp > 0) {
            m.put("lastDirtyTimestamp", String.valueOf(i.lastDirtyTimestamp));
        }
        putIfNotNull(m, "actionType", i.actionType);
        putIfNotNull(m, "asgName", i.asgName);
        return m;
    }

    private static Map<String, Object> portMap(int port, boolean enabled) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("$", port);
        map.put("@enabled", String.valueOf(enabled));
        return map;
    }

    private static String dataCenterClass(EurekaInstance i) {
        if (i.dataCenterClass != null && !i.dataCenterClass.isBlank()) {
            return i.dataCenterClass;
        }
        return i.isAmazonDataCenter()
                ? "com.netflix.appinfo.AmazonInfo"
                : "com.netflix.appinfo.InstanceInfo$DefaultDataCenterInfo";
    }

    private static void putIfNotNull(Map<String, Object> map, String key, String value) {
        if (value != null) {
            map.put(key, value);
        }
    }

    static String xml(EurekaRegistry.ApplicationsSnapshot snapshot) {
        StringBuilder sb = new StringBuilder(1024);
        sb.append("<applications>");
        element(sb, "versions_delta", String.valueOf(snapshot.version()));
        element(sb, "apps_hashcode", snapshot.appsHashCode());
        for (EurekaRegistry.ApplicationSnapshot app : snapshot.applications()) {
            sb.append("<application>");
            element(sb, "name", app.name());
            for (EurekaInstance instance : app.instances()) {
                sb.append("<instance>");
                appendInstanceXml(sb, instance);
                sb.append("</instance>");
            }
            sb.append("</application>");
        }
        sb.append("</applications>");
        return sb.toString();
    }

    static String xml(EurekaRegistry.ApplicationSnapshot application) {
        StringBuilder sb = new StringBuilder(1024);
        sb.append("<application>");
        element(sb, "name", application.name());
        for (EurekaInstance instance : application.instances()) {
            sb.append("<instance>");
            appendInstanceXml(sb, instance);
            sb.append("</instance>");
        }
        sb.append("</application>");
        return sb.toString();
    }

    static String xml(EurekaInstance instance) {
        StringBuilder sb = new StringBuilder(1024);
        sb.append("<instance>");
        appendInstanceXml(sb, instance);
        sb.append("</instance>");
        return sb.toString();
    }

    private static void appendInstanceXml(StringBuilder sb, EurekaInstance i) {
        element(sb, "instanceId", i.instanceId);
        element(sb, "hostName", i.hostName);
        element(sb, "app", i.app);
        element(sb, "ipAddr", i.ipAddr);
        if (i.sid != null && !"na".equals(i.sid) && !"unknown".equals(i.sid)) {
            element(sb, "sid", i.sid);
        }
        element(sb, "status", i.status);
        // XStream converter uses the lower-case spelling in XML.
        element(sb, "overriddenstatus", i.overriddenStatus);
        sb.append("<port enabled=\"").append(i.portEnabled).append("\">").append(i.port).append("</port>");
        sb.append("<securePort enabled=\"").append(i.securePortEnabled).append("\">").append(i.securePort).append("</securePort>");
        element(sb, "countryId", String.valueOf(i.countryId));

        sb.append("<dataCenterInfo class=\"").append(escapeAttr(dataCenterClass(i))).append("\">");
        element(sb, "name", i.dataCenterName);
        if (i.isAmazonDataCenter()) {
            sb.append("<metadata>");
            for (Map.Entry<String, String> entry : i.dataCenterMetadata.entrySet()) {
                element(sb, entry.getKey(), entry.getValue());
            }
            sb.append("</metadata>");
        }
        sb.append("</dataCenterInfo>");

        EurekaInstance.LeaseInfo lease = i.leaseInfo;
        sb.append("<leaseInfo>");
        element(sb, "renewalIntervalInSecs", String.valueOf(lease.renewalIntervalInSecs));
        element(sb, "durationInSecs", String.valueOf(lease.durationInSecs));
        element(sb, "registrationTimestamp", String.valueOf(lease.registrationTimestamp));
        element(sb, "lastRenewalTimestamp", String.valueOf(lease.lastRenewalTimestamp));
        element(sb, "evictionTimestamp", String.valueOf(lease.evictionTimestamp));
        element(sb, "serviceUpTimestamp", String.valueOf(lease.serviceUpTimestamp));
        sb.append("</leaseInfo>");

        if (i.metadata.isEmpty()) {
            sb.append("<metadata class=\"java.util.Collections$EmptyMap\"></metadata>");
        } else {
            sb.append("<metadata>");
            for (Map.Entry<String, String> entry : i.metadata.entrySet()) {
                element(sb, entry.getKey(), entry.getValue());
            }
            sb.append("</metadata>");
        }
        element(sb, "appGroupName", i.appGroupName);
        element(sb, "homePageUrl", i.homePageUrl);
        element(sb, "statusPageUrl", i.statusPageUrl);
        element(sb, "healthCheckUrl", i.healthCheckUrl);
        element(sb, "secureHealthCheckUrl", i.secureHealthCheckUrl);
        element(sb, "vipAddress", i.vipAddress);
        element(sb, "secureVipAddress", i.secureVipAddress);
        element(sb, "isCoordinatingDiscoveryServer",
                i.isCoordinatingDiscoveryServer == null ? "false" : i.isCoordinatingDiscoveryServer);
        if (i.lastUpdatedTimestamp > 0) {
            element(sb, "lastUpdatedTimestamp", String.valueOf(i.lastUpdatedTimestamp));
        }
        if (i.lastDirtyTimestamp > 0) {
            element(sb, "lastDirtyTimestamp", String.valueOf(i.lastDirtyTimestamp));
        }
        element(sb, "actionType", i.actionType);
        element(sb, "asgName", i.asgName);
    }

    private static void element(StringBuilder sb, String tag, String value) {
        if (value == null) {
            return;
        }
        sb.append('<').append(tag).append('>').append(escapeXml(value)).append("</").append(tag).append('>');
    }

    private static String escapeXml(String value) {
        StringBuilder sb = new StringBuilder(value.length() + 16);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '&' -> sb.append("&amp;");
                case '<' -> sb.append("&lt;");
                case '>' -> sb.append("&gt;");
                case '"' -> sb.append("&quot;");
                case '\'' -> sb.append("&apos;");
                default -> sb.append(c);
            }
        }
        return sb.toString();
    }

    private static String escapeAttr(String value) {
        return escapeXml(value);
    }

    private static String writeJson(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (Exception e) {
            throw new IllegalStateException("JSON serialization failed", e);
        }
    }

    // ------------------------------------------------------------------ deserialization (registration)

    static EurekaInstance parse(String body, boolean xml) {
        return xml ? parseXml(body) : parseJson(body);
    }

    static EurekaInstance parseJson(String body) {
        JsonNode root;
        try {
            root = MAPPER.readTree(body);
        } catch (Exception e) {
            throw new IllegalArgumentException("请求体不是合法 JSON: " + e.getMessage());
        }
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("请求体必须是 JSON 对象");
        }
        JsonNode node = root.get("instance");
        if (node == null || !node.isObject()) {
            node = root;
        }
        EurekaInstance inst = new EurekaInstance();
        inst.instanceId = text(node, "instanceId");
        inst.hostName = text(node, "hostName");
        inst.app = text(node, "app");
        inst.ipAddr = text(node, "ipAddr");
        String sid = text(node, "sid");
        if (sid != null) {
            inst.sid = sid;
        }
        String status = text(node, "status");
        if (status != null) {
            inst.status = normalizeStatus(status);
        }
        String overridden = node.has("overriddenStatus")
                ? text(node, "overriddenStatus")
                : text(node, "overriddenstatus");
        if (overridden != null) {
            inst.overriddenStatus = normalizeStatus(overridden);
        }
        parseJsonPort(node.get("port"), inst, false);
        parseJsonPort(node.get("securePort"), inst, true);
        JsonNode country = node.get("countryId");
        if (country != null && !country.isNull()) {
            inst.countryId = (int) asLong(country, 1);
        }
        JsonNode dataCenter = node.get("dataCenterInfo");
        if (dataCenter != null && dataCenter.isObject()) {
            String name = text(dataCenter, "name");
            if (name != null) {
                inst.dataCenterName = name;
            }
            inst.dataCenterClass = text(dataCenter, "@class");
            JsonNode dcMetadata = dataCenter.get("metadata");
            if (dcMetadata != null && dcMetadata.isObject()) {
                readMetadataObject(dcMetadata, inst.dataCenterMetadata);
            }
        }
        JsonNode lease = node.get("leaseInfo");
        if (lease != null && lease.isObject()) {
            EurekaInstance.LeaseInfo l = inst.leaseInfo;
            l.renewalIntervalInSecs = (int) asLong(lease.get("renewalIntervalInSecs"), 30);
            l.durationInSecs = (int) asLong(lease.get("durationInSecs"), 90);
            l.registrationTimestamp = asLong(lease.get("registrationTimestamp"), 0);
            l.lastRenewalTimestamp = asLong(lease.get("lastRenewalTimestamp"), 0);
            if (l.lastRenewalTimestamp == 0) {
                l.lastRenewalTimestamp = asLong(lease.get("renewalTimestamp"), 0);
            }
            l.evictionTimestamp = asLong(lease.get("evictionTimestamp"), 0);
            l.serviceUpTimestamp = asLong(lease.get("serviceUpTimestamp"), 0);
        }
        JsonNode metadata = node.get("metadata");
        if (metadata != null && metadata.isObject()) {
            readMetadataObject(metadata, inst.metadata);
        }
        inst.appGroupName = text(node, "appGroupName");
        inst.homePageUrl = text(node, "homePageUrl");
        inst.statusPageUrl = text(node, "statusPageUrl");
        inst.healthCheckUrl = text(node, "healthCheckUrl");
        inst.secureHealthCheckUrl = text(node, "secureHealthCheckUrl");
        inst.vipAddress = text(node, "vipAddress");
        inst.secureVipAddress = text(node, "secureVipAddress");
        String coordinating = text(node, "isCoordinatingDiscoveryServer");
        if (coordinating != null) {
            inst.isCoordinatingDiscoveryServer = coordinating;
        }
        inst.lastUpdatedTimestamp = asLong(node.get("lastUpdatedTimestamp"), 0);
        inst.lastDirtyTimestamp = asLong(node.get("lastDirtyTimestamp"), 0);
        inst.asgName = text(node, "asgName");
        return inst;
    }

    private static void parseJsonPort(JsonNode portNode, EurekaInstance instance, boolean secure) {
        if (portNode == null || portNode.isNull()) {
            return;
        }
        int port = secure ? instance.securePort : instance.port;
        boolean enabled = secure ? instance.securePortEnabled : instance.portEnabled;
        if (portNode.isObject()) {
            JsonNode value = portNode.get("$");
            if (value != null && !value.isNull()) {
                port = (int) asLong(value, port);
            }
            JsonNode flag = portNode.get("@enabled");
            if (flag != null && !flag.isNull()) {
                enabled = flag.isBoolean()
                        ? flag.booleanValue()
                        : !"false".equalsIgnoreCase(flag.asString().trim());
            }
        } else if (portNode.isNumber() || portNode.isTextual()) {
            port = (int) asLong(portNode, port);
        }
        if (secure) {
            instance.securePort = port;
            instance.securePortEnabled = enabled;
        } else {
            instance.port = port;
            instance.portEnabled = enabled;
        }
    }

    private static void readMetadataObject(JsonNode object, Map<String, String> target) {
        for (Map.Entry<String, JsonNode> entry : object.properties()) {
            if ("@class".equals(entry.getKey())) {
                continue;
            }
            target.put(entry.getKey(), entry.getValue().isNull() ? "" : entry.getValue().asString());
        }
    }

    static EurekaInstance parseXml(String body) {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(false);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setXIncludeAware(false);
            factory.setExpandEntityReferences(false);
            Document document = factory.newDocumentBuilder().parse(new InputSource(new StringReader(body)));
            Element root = document.getDocumentElement();
            if (root == null) {
                throw new IllegalArgumentException("XML 为空");
            }
            Element instanceElement = root;
            if (!"instance".equalsIgnoreCase(root.getTagName())) {
                Element nested = firstChildElement(root, "instance");
                if (nested != null) {
                    instanceElement = nested;
                }
            }
            EurekaInstance instance = new EurekaInstance();
            for (Node child = instanceElement.getFirstChild(); child != null; child = child.getNextSibling()) {
                if (!(child instanceof Element el)) {
                    continue;
                }
                String tag = el.getTagName();
                String text = el.getTextContent() == null ? "" : el.getTextContent().trim();
                switch (tag) {
                    case "instanceId" -> instance.instanceId = text;
                    case "hostName" -> instance.hostName = text;
                    case "app" -> instance.app = text;
                    case "ipAddr" -> instance.ipAddr = text;
                    case "sid" -> instance.sid = text;
                    case "status" -> instance.status = normalizeStatus(text);
                    case "overriddenstatus", "overriddenStatus" -> instance.overriddenStatus = normalizeStatus(text);
                    case "port" -> {
                        instance.port = parseInt(text, 7001);
                        instance.portEnabled = !"false".equalsIgnoreCase(el.getAttribute("enabled"));
                    }
                    case "securePort" -> {
                        instance.securePort = parseInt(text, 7002);
                        instance.securePortEnabled = "true".equalsIgnoreCase(el.getAttribute("enabled"));
                    }
                    case "countryId" -> instance.countryId = parseInt(text, 1);
                    case "dataCenterInfo" -> parseXmlDataCenter(el, instance);
                    case "leaseInfo" -> parseXmlLease(el, instance.leaseInfo);
                    case "metadata" -> parseXmlMetadata(el, instance.metadata);
                    case "appGroupName" -> instance.appGroupName = emptyToNull(text);
                    case "homePageUrl" -> instance.homePageUrl = emptyToNull(text);
                    case "statusPageUrl" -> instance.statusPageUrl = emptyToNull(text);
                    case "healthCheckUrl" -> instance.healthCheckUrl = emptyToNull(text);
                    case "secureHealthCheckUrl" -> instance.secureHealthCheckUrl = emptyToNull(text);
                    case "vipAddress" -> instance.vipAddress = emptyToNull(text);
                    case "secureVipAddress" -> instance.secureVipAddress = emptyToNull(text);
                    case "isCoordinatingDiscoveryServer" -> {
                        if (!text.isEmpty()) {
                            instance.isCoordinatingDiscoveryServer = text;
                        }
                    }
                    case "lastUpdatedTimestamp" -> instance.lastUpdatedTimestamp = parseLongOrZero(text);
                    case "lastDirtyTimestamp" -> instance.lastDirtyTimestamp = parseLongOrZero(text);
                    case "asgName" -> instance.asgName = emptyToNull(text);
                    default -> {
                        // ignore unknown elements (actionType, identifyingAttribute, ...)
                    }
                }
            }
            return instance;
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("请求体不是合法 XML: " + e.getMessage());
        }
    }

    private static Element firstChildElement(Element parent, String tag) {
        for (Node child = parent.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (child instanceof Element el && tag.equals(el.getTagName())) {
                return el;
            }
        }
        return null;
    }

    private static void parseXmlDataCenter(Element element, EurekaInstance instance) {
        String className = element.getAttribute("class");
        if (className != null && !className.isBlank()) {
            instance.dataCenterClass = className;
        }
        for (Node child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (!(child instanceof Element el)) {
                continue;
            }
            if ("name".equals(el.getTagName())) {
                String text = el.getTextContent() == null ? "" : el.getTextContent().trim();
                if (!text.isEmpty()) {
                    instance.dataCenterName = text;
                }
            } else if ("metadata".equals(el.getTagName())) {
                parseXmlMetadata(el, instance.dataCenterMetadata);
            }
        }
    }

    private static void parseXmlLease(Element element, EurekaInstance.LeaseInfo lease) {
        for (Node child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (!(child instanceof Element el)) {
                continue;
            }
            String text = el.getTextContent() == null ? "" : el.getTextContent().trim();
            switch (el.getTagName()) {
                case "renewalIntervalInSecs" -> lease.renewalIntervalInSecs = parseInt(text, 30);
                case "durationInSecs" -> lease.durationInSecs = parseInt(text, 90);
                case "registrationTimestamp" -> lease.registrationTimestamp = parseLongOrZero(text);
                case "lastRenewalTimestamp" -> lease.lastRenewalTimestamp = parseLongOrZero(text);
                case "renewalTimestamp" -> {
                    if (lease.lastRenewalTimestamp == 0) {
                        lease.lastRenewalTimestamp = parseLongOrZero(text);
                    }
                }
                case "evictionTimestamp" -> lease.evictionTimestamp = parseLongOrZero(text);
                case "serviceUpTimestamp" -> lease.serviceUpTimestamp = parseLongOrZero(text);
                default -> {
                    // ignore
                }
            }
        }
    }

    private static void parseXmlMetadata(Element element, Map<String, String> target) {
        for (Node child = element.getFirstChild(); child != null; child = child.getNextSibling()) {
            if (!(child instanceof Element el)) {
                continue;
            }
            String key = el.getTagName();
            if ("@class".equals(key)) {
                continue;
            }
            target.put(key, el.getTextContent() == null ? "" : el.getTextContent());
        }
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull() || value.isMissingNode()) {
            return null;
        }
        return value.asString();
    }

    private static long asLong(JsonNode node, long defaultValue) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return defaultValue;
        }
        if (node.isNumber()) {
            return node.asLong();
        }
        if (node.isTextual()) {
            try {
                return Long.parseLong(node.asString().trim());
            } catch (NumberFormatException e) {
                return defaultValue;
            }
        }
        if (node.isBoolean()) {
            return node.booleanValue() ? 1L : 0L;
        }
        return defaultValue;
    }

    private static int parseInt(String value, int defaultValue) {
        if (value == null || value.isBlank()) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value.trim());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    private static long parseLongOrZero(String value) {
        if (value == null || value.isBlank()) {
            return 0L;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private static String emptyToNull(String value) {
        return value == null || value.isEmpty() ? null : value;
    }

    private static String normalizeStatus(String raw) {
        String status = raw == null ? "" : raw.trim().toUpperCase(Locale.ROOT);
        if (!EurekaInstance.STATUSES.contains(status)) {
            throw new IllegalArgumentException("未知的 InstanceStatus: " + raw);
        }
        return status;
    }

    /**
     * Validates the fields required by the real Eureka register endpoint.
     */
    static void validateForRegistration(EurekaInstance instance) {
        if (isBlank(instance.instanceId)) {
            throw new IllegalArgumentException("Missing instanceId");
        }
        if (isBlank(instance.hostName)) {
            throw new IllegalArgumentException("Missing hostname");
        }
        if (isBlank(instance.ipAddr)) {
            throw new IllegalArgumentException("Missing ip address");
        }
        if (isBlank(instance.app)) {
            throw new IllegalArgumentException("Missing appName");
        }
        if (isBlank(instance.dataCenterName)) {
            throw new IllegalArgumentException("Missing dataCenterInfo Name");
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
