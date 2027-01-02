package io.mwone.plugins.xxljob;

import io.mwone.core.plugin.ApiSchemas;
import io.mwone.core.plugin.CurlExampleView;
import io.mwone.core.plugin.ManagementApiView;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * AI/CLI management API documentation for the XXL-JOB admin plugin.
 */
final class XxlJobManagementDocs {

    private static final String BASE = "/api/plugins/xxl-job-3";

    private XxlJobManagementDocs() {
    }

    static List<ManagementApiView> apis() {
        List<ManagementApiView> apis = new ArrayList<>();
        apis.add(executorsApi());
        apis.add(triggerApi());
        apis.add(recordsApi());
        apis.add(recordApi());
        apis.add(deleteRecordsApi());
        apis.add(deleteExecutorApi());
        return apis;
    }

    static Map<String, Map<String, Object>> schemas() {
        Map<String, Map<String, Object>> schemas = new LinkedHashMap<>();
        schemas.put("XxlJobExecutor", executorSchema());
        schemas.put("XxlJobTriggerRequest", triggerRequestSchema());
        schemas.put("XxlJobTriggerRecord", recordSchema());
        return schemas;
    }

    static List<CurlExampleView> examples() {
        return List.of(
                new CurlExampleView("Trigger demoJobHandler with jobId and wait up to 3000 ms for the callback "
                                + "(requires a live executor registered for appName my-executor)",
                        "curl -sS -X POST '{{indexUrl}}" + BASE + "/trigger' "
                                + "-H 'Content-Type: application/json' -H 'Accept: application/json' "
                                + "-d '{\"appName\":\"my-executor\",\"jobHandler\":\"demoJobHandler\","
                                + "\"executorParams\":\"hello\",\"jobId\":123456789,\"waitMs\":3000}'"),
                new CurlExampleView("Trigger through the executorHandler alias and target one executorAddress",
                        "curl -sS -X POST '{{indexUrl}}" + BASE + "/trigger' "
                                + "-H 'Content-Type: application/json' -H 'Accept: application/json' "
                                + "-d '{\"appName\":\"my-executor\",\"executorHandler\":\"demoJobHandler\","
                                + "\"executorAddress\":\"http://127.0.0.1:9999/\",\"waitMs\":3000}'"),
                new CurlExampleView("List the newest successful trigger records",
                        "curl -sS '{{indexUrl}}" + BASE + "/records?limit=20&status=SUCCESS'"),
                new CurlExampleView("Clear all trigger records before the next test",
                        "curl -sS -X DELETE '{{indexUrl}}" + BASE + "/records'"),
                new CurlExampleView("List expired executors and remove one by address for test isolation",
                        "curl -sS '{{indexUrl}}" + BASE + "/executors?includeExpired=true' && "
                                + "curl -sS -X DELETE '{{indexUrl}}" + BASE
                                + "/executors/127.0.0.1:9999'"));
    }

    static List<String> notes(String adminBase) {
        List<String> notes = new ArrayList<>();
        notes.add("Management endpoints use the canonical prefix " + BASE + "/** on the index port; the legacy "
                + "prefix /api/xxl-job/** is still accepted as an alias for older scripts. Executor registration, "
                + "removal and execution callbacks run on the admin data port (default 8081). An executor with "
                + "appName my-executor must be alive in GET /executors for a trigger to reach an executor. Real 3.4.2 "
                + "executors register themselves; a manual registration request is: curl -sS -X POST '" + adminBase
                + "/api/registry' -H 'Content-Type: application/json' -H 'XXL-JOB-ACCESS-TOKEN: default_token' "
                + "-d '{\"registryGroup\":\"EXECUTOR\",\"registryKey\":\"my-executor\","
                + "\"registryValue\":\"http://127.0.0.1:9999/\"}'. The registryValue must point to a live executor "
                + "/run endpoint reachable from the simulator (and the token must match when access-token is "
                + "configured).");
        notes.add("Cross-machine deployment: registryValue http://127.0.0.1:9999/ (or any localhost/127.x address) "
                + "works only when the executor runs on the same machine as mw-in-one. When they are on different "
                + "machines, let the executor declare its own reachable address: set xxl.job.executor.ip to its "
                + "LAN/public IP (xxl.job.executor.port is appended), or set xxl.job.executor.address directly to "
                + "http://<reachable-ip>:<port>/. The simulator logs a WARN when an executor registers a loopback "
                + "address. Ensure the simulator host can reach that executor address.");
        notes.add("Trigger request fields: appName (required), jobHandler (required; alias executorHandler is also "
                + "accepted), executorParams (optional, default \"\"), waitMs (optional, default sim.plugins.xxl-job-3."
                + "wait-ms, clamped 0..10000), jobId (optional positive jobId; defaults to a stable hash of "
                + "jobHandler) and executorAddress (optional). Without executorAddress the earliest-registered alive "
                + "executor for appName is used. With executorAddress, only the alive executor registered for "
                + "appName at that address is selected (comparison ignores a missing http:// scheme and trailing "
                + "slashes); if none matches the record status is NO_EXECUTOR with a clear message.");
        notes.add("waitMs: default sim.plugins.xxl-job-3.wait-ms (3000); clamped to 0..10000. waitMs=0 is "
                + "asynchronous: once the executor accepts /run the response usually has status RUNNING, then poll "
                + "/records or /records/{id}. waitMs>0 waits for a callback; if none arrives the record becomes "
                + "TIMEOUT. A late callback still replaces TIMEOUT with its final result and adds "
                + "'(received after wait timeout)' to message.");
        notes.add("status enum: SUCCESS = callback handleCode 200; FAILED = callback handleCode 500 (or another "
                + "non-200 code), or /run transport/HTTP/JSON failure; TIMEOUT = no callback within waitMs or "
                + "callback handleCode 502 (wait-timeout TIMEOUT can still be updated by a late callback); "
                + "NO_EXECUTOR = no matching alive executor for appName at trigger time; REJECTED = executor /run "
                + "returned a non-200 Response, including an unknown jobHandler; RUNNING = executor accepted the "
                + "trigger and no callback has arrived yet.");
        notes.add("Trigger results: NO_EXECUTOR, REJECTED, FAILED and TIMEOUT are returned as HTTP 200 with a "
                + "record, not as an HTTP error. Unknown jobHandler is reported by the executor (usually REJECTED "
                + "with the executor message). Bad trigger input (missing appName/jobHandler, invalid JSON) returns "
                + "HTTP 400 {\"code\":\"bad_request\",\"message\":\"...\"}.");
        notes.add("Records: GET /records returns newest first; limit defaults to 50, limit<=0 yields [], and "
                + "limit is capped by max-records (default 200, oldest evicted first). status is optional and "
                + "matched case-insensitively against the enum above (an unknown status returns HTTP 400). "
                + "DELETE /records removes all records, or only records with the optional status, and returns the "
                + "removed count; it does not remove registered executors.");
        notes.add("Executors: GET /executors returns alive executors by default; includeExpired=true also returns "
                + "expired entries with alive=false. Expired entries are never selected for triggers and remain in "
                + "memory so tests can inspect or remove them; DELETE /executors/{address} (or DELETE /executors"
                + "?address=http%3A%2F%2Fhost%3Aport%2F) removes matching entries "
                + "(optional appName query narrows by app name; comparison normalizes scheme/trailing slash) and "
                + "returns the removed count plus the normalized address (http(s):// scheme, lowercase, no "
                + "trailing slash); appName is echoed only when supplied. It works without needing the admin data "
                + "port or access token. Executors and "
                + "records are memory-only and lost on restart. HTML page /pages/xxl-job-3/index.html is for "
                + "humans; use these JSON APIs for automation.");
        return notes;
    }

    private static ManagementApiView executorsApi() {
        return ManagementApiView.builder("listXxlJobExecutors", "GET", BASE + "/executors")
                .summary("List XXL-JOB executors (alive only by default, optionally including expired ones)")
                .description("Returns executors sorted by appName, registration time and address. By default only "
                        + "executors whose last heartbeat is within executor-timeout-seconds (default 90 s) are "
                        + "returned, with alive=true. With includeExpired=true expired entries are included too, "
                        + "with alive=false. Expired entries are kept for inspection and explicit cleanup; "
                        + "triggers never select them.")
                .acceptJson()
                .queryParam("includeExpired", false,
                        "When true, also return expired executors with alive=false (default false)",
                        "true")
                .response("200", "Executor array", List.of(executorExample()),
                        ApiSchemas.array(ApiSchemas.ref("XxlJobExecutor")))
                .build();
    }

    private static ManagementApiView triggerApi() {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("appName", "my-executor");
        request.put("jobHandler", "demoJobHandler");
        request.put("executorParams", "hello");
        request.put("executorAddress", "http://127.0.0.1:9999/");
        request.put("jobId", 123456789);
        request.put("waitMs", 3000);
        return ManagementApiView.builder("triggerXxlJob", "POST", BASE + "/trigger")
                .summary("Manually trigger one JobHandler on the earliest alive executor or a specific executorAddress")
                .description("Selects the earliest-registered alive executor for appName, or the alive executor "
                        + "registered for appName at executorAddress when supplied. Sends a 3.4.2 TriggerRequest to "
                        + "its POST /run, then waits up to waitMs for the callback. Returns the full trigger record "
                        + "object (HTTP 200) for every execution state including NO_EXECUTOR, REJECTED, FAILED and "
                        + "TIMEOUT. jobHandler may be sent under its official alias executorHandler.")
                .jsonHeaders()
                .requestBody(true, request, ApiSchemas.ref("XxlJobTriggerRequest"))
                .response("200", "Trigger record after the wait (status may be SUCCESS, FAILED, TIMEOUT, "
                        + "NO_EXECUTOR, REJECTED or RUNNING)", successRecordExample(),
                        ApiSchemas.ref("XxlJobTriggerRecord"))
                .response("400", "Missing appName/jobHandler or body is not a JSON object",
                        errorExample("bad_request", "jobHandler is required"))
                .build();
    }

    private static ManagementApiView recordsApi() {
        return ManagementApiView.builder("listXxlJobRecords", "GET", BASE + "/records")
                .summary("List trigger records, newest first, optionally filtered by status")
                .description("limit defaults to 50; limit<=0 returns []; values above max-records are clamped. "
                        + "status is optional and is matched case-insensitively against SUCCESS, FAILED, TIMEOUT, "
                        + "NO_EXECUTOR, REJECTED, RUNNING; filtering happens before limit.")
                .acceptJson()
                .queryParam("limit", false, "Maximum records to return (default 50, 0 returns an empty array)",
                        "50")
                .queryParam("status", false,
                        "Only return records in this state: SUCCESS, FAILED, TIMEOUT, NO_EXECUTOR, REJECTED, RUNNING",
                        "SUCCESS")
                .response("200", "Newest-first record array",
                        List.of(successRecordExample()),
                        ApiSchemas.array(ApiSchemas.ref("XxlJobTriggerRecord")))
                .response("400", "Unknown status value",
                        errorExample("bad_request", "Unknown status: DONE; allowed: RUNNING, SUCCESS, FAILED, "
                                + "TIMEOUT, NO_EXECUTOR, REJECTED"))
                .build();
    }

    private static ManagementApiView recordApi() {
        return ManagementApiView.builder("getXxlJobRecord", "GET", BASE + "/records/{id}")
                .summary("Read one trigger record by id/logId")
                .description("The id path value is the trigger record id, which equals logId. Records evicted "
                        + "by the max-records cap are no longer found.")
                .acceptJson()
                .pathParam("id", "Trigger record id (= logId)", "1767250000001")
                .response("200", "Trigger record", successRecordExample(),
                        ApiSchemas.ref("XxlJobTriggerRecord"))
                .response("404", "Record not found",
                        errorExample("not_found", "Trigger record not found: 123"))
                .build();
    }

    private static ManagementApiView deleteRecordsApi() {
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("deleted", 2);
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("deleted", ApiSchemas.integer("number of removed records"));
        return ManagementApiView.builder("deleteXxlJobRecords", "DELETE", BASE + "/records")
                .summary("Clear trigger records for test isolation")
                .description("Without status, removes all trigger records. With status, removes only records in "
                        + "that state. Does not clear registered executors, and does not change the running "
                        + "execution itself. Returns the removed count.")
                .acceptJson()
                .queryParam("status", false,
                        "Optional status filter: SUCCESS, FAILED, TIMEOUT, NO_EXECUTOR, REJECTED, RUNNING",
                        "SUCCESS")
                .response("200", "Deleted record count", deleted,
                        ApiSchemas.object(props, "deleted"))
                .response("400", "Unknown status value",
                        errorExample("bad_request", "Unknown status: DONE; allowed: RUNNING, SUCCESS, FAILED, "
                                + "TIMEOUT, NO_EXECUTOR, REJECTED"))
                .build();
    }

    private static ManagementApiView deleteExecutorApi() {
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("deleted", 1);
        deleted.put("address", "http://127.0.0.1:9999");
        deleted.put("appName", "my-executor");
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("deleted", ApiSchemas.integer("number of removed executor entries"));
        props.put("address", ApiSchemas.string("normalized executor address (http(s):// scheme, lowercase, "
                + "no trailing slash) echoed even when deleted=0"));
        props.put("appName", ApiSchemas.string("appName filter echoed when supplied via the appName query "
                + "parameter; omitted otherwise"));
        return ManagementApiView.builder("deleteXxlJobExecutor", "DELETE", BASE + "/executors/{address}")
                .summary("Remove one executor entry by address for test isolation")
                .description("Removes every registry entry whose address matches (comparison normalizes a missing "
                        + "http:// scheme and trailing slashes) and, when appName is supplied, whose appName matches. "
                        + "The response address is normalized to a lowercase http(s):// address without a trailing "
                        + "slash (so both path host:port and query address forms return the same value); appName is "
                        + "included only when supplied. Works for alive and expired entries without calling the admin "
                        + "data port or using the access token. Idempotent: returns deleted=0 when nothing matches.")
                .acceptJson()
                .pathParam("address", "Registered executor address without '/' (for example 127.0.0.1:9999; "
                        + "case-insensitive match after normalization) or pass the full address via the address query parameter",
                        "127.0.0.1:9999")
                .queryParam("appName", false, "Optional appName filter when the same address is registered for "
                        + "multiple appNames", "my-executor")
                .queryParam("address", false, "Full executor address; use this instead of the path segment when "
                        + "the address contains '/' (for example http://127.0.0.1:9999/)", "http://127.0.0.1:9999/")
                .response("200", "Deleted executor count", deleted,
                        ApiSchemas.object(props, "deleted", "address"))
                .response("400", "Empty or invalid executor address",
                        errorExample("bad_request",
                                "executor address is required in the path or address query parameter"))
                .build();
    }

    private static Map<String, Object> errorExample(String code, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("code", code);
        body.put("message", message);
        return body;
    }

    private static Map<String, Object> executorExample() {
        Map<String, Object> executor = new LinkedHashMap<>();
        executor.put("appName", "my-executor");
        executor.put("address", "http://127.0.0.1:9999/");
        executor.put("alive", true);
        executor.put("registeredAt", 1767250000000L);
        executor.put("lastRegistryTime", 1767250030000L);
        executor.put("ageMs", 1200L);
        return executor;
    }

    private static Map<String, Object> successRecordExample() {
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("id", 1767250000001L);
        record.put("logId", 1767250000001L);
        record.put("appName", "my-executor");
        record.put("jobHandler", "demoJobHandler");
        record.put("executorParams", "hello");
        record.put("executorAddress", "http://127.0.0.1:9999/");
        record.put("jobId", 123456789);
        record.put("status", "SUCCESS");
        record.put("message", "callback success (handleCode=200)");
        record.put("result", "done:hello");
        record.put("handleCode", 200);
        record.put("createdAt", 1767250000000L);
        record.put("updatedAt", 1767250000500L);
        record.put("callbackAt", 1767250000450L);
        return record;
    }

    private static Map<String, Object> executorSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("appName", ApiSchemas.string());
        props.put("address", ApiSchemas.string());
        props.put("alive", ApiSchemas.bool());
        props.put("registeredAt", ApiSchemas.integer("first registration time, epoch millis"));
        props.put("lastRegistryTime", ApiSchemas.integer("last heartbeat time, epoch millis"));
        props.put("ageMs", ApiSchemas.integer("milliseconds since lastRegistryTime"));
        return ApiSchemas.object(props, "appName", "address", "alive", "registeredAt",
                "lastRegistryTime", "ageMs");
    }

    private static Map<String, Object> triggerRequestSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("appName", ApiSchemas.string("target executor appName"));
        props.put("jobHandler", ApiSchemas.string("JobHandler name (alias executorHandler is also accepted)"));
        props.put("executorParams", ApiSchemas.string("parameters passed to the handler, default empty string"));
        props.put("executorAddress", ApiSchemas.nullable(ApiSchemas.string(
                "optional registered executor address; selects that alive executor instead of the earliest one")));
        props.put("waitMs", ApiSchemas.integer("callback wait in ms, default 3000, clamped to 0..10000"));
        props.put("jobId", ApiSchemas.integer("optional positive jobId; defaults to a stable hash of jobHandler"));
        return ApiSchemas.object(props, "appName", "jobHandler");
    }

    private static Map<String, Object> recordSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("id", ApiSchemas.integer("trigger record id, same value as logId"));
        props.put("logId", ApiSchemas.integer("execution log id sent to the executor and used for callback matching"));
        props.put("appName", ApiSchemas.string());
        props.put("jobHandler", ApiSchemas.string());
        props.put("executorParams", ApiSchemas.string());
        props.put("executorAddress", ApiSchemas.nullable(ApiSchemas.string("selected executor address, null for NO_EXECUTOR")));
        props.put("jobId", ApiSchemas.integer());
        props.put("status", ApiSchemas.enumString(XxlJobRecord.STATUSES));
        props.put("message", ApiSchemas.string("human-readable current state / failure detail"));
        props.put("result", ApiSchemas.nullable(ApiSchemas.string("callback handleMsg, null before callback")));
        props.put("handleCode", ApiSchemas.nullable(ApiSchemas.integer("callback handleCode, null before callback")));
        props.put("createdAt", ApiSchemas.integer("creation time, epoch millis"));
        props.put("updatedAt", ApiSchemas.integer("last update time, epoch millis"));
        props.put("callbackAt", ApiSchemas.nullable(ApiSchemas.integer("callback receive time, epoch millis")));
        return ApiSchemas.object(props, "id", "logId", "appName", "jobHandler", "executorParams",
                "executorAddress", "jobId", "status", "message", "result", "handleCode", "createdAt",
                "updatedAt", "callbackAt");
    }
}
