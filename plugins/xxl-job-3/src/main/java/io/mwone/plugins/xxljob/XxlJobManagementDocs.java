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

    private XxlJobManagementDocs() {
    }

    static List<ManagementApiView> apis() {
        List<ManagementApiView> apis = new ArrayList<>();
        apis.add(executorsApi());
        apis.add(triggerApi());
        apis.add(recordsApi());
        apis.add(recordApi());
        apis.add(deleteRecordsApi());
        return apis;
    }

    static List<CurlExampleView> examples() {
        return List.of(
                new CurlExampleView("Trigger demoJobHandler and wait up to 3000 ms for the callback "
                                + "(requires a live executor registered for appName my-executor)",
                        "curl -sS -X POST '{{indexUrl}}/api/xxl-job/trigger' "
                                + "-H 'Content-Type: application/json' -H 'Accept: application/json' "
                                + "-d '{\"appName\":\"my-executor\",\"jobHandler\":\"demoJobHandler\","
                                + "\"executorParams\":\"hello\",\"waitMs\":3000}'"),
                new CurlExampleView("List the newest successful trigger records",
                        "curl -sS '{{indexUrl}}/api/xxl-job/records?limit=20&status=SUCCESS'"),
                new CurlExampleView("Clear all trigger records before the next test",
                        "curl -sS -X DELETE '{{indexUrl}}/api/xxl-job/records'"));
    }

    static List<String> notes(String adminBase) {
        List<String> notes = new ArrayList<>();
        notes.add("Management endpoints run on the index port. Executor registration, removal and execution "
                + "callbacks run on the admin data port (default 8081); an executor with appName my-executor must "
                + "be alive in GET /executors for a trigger to reach an executor. Real 3.4.2 executors register "
                + "themselves; a manual registration request is: curl -sS -X POST '" + adminBase + "/api/registry' "
                + "-H 'Content-Type: application/json' -H 'XXL-JOB-ACCESS-TOKEN: default_token' "
                + "-d '{\"registryGroup\":\"EXECUTOR\",\"registryKey\":\"my-executor\","
                + "\"registryValue\":\"http://127.0.0.1:9999/\"}'. The registryValue must point to a live "
                + "executor /run endpoint (and the token must match when access-token is configured).");
        notes.add("waitMs: default sim.plugins.xxl-job-3.wait-ms (3000); clamped to 0..10000. waitMs=0 is "
                + "asynchronous: once the executor accepts /run the response usually has status RUNNING, then poll "
                + "/records or /records/{id}. waitMs>0 waits for a callback; if none arrives the record becomes "
                + "TIMEOUT. A late callback still replaces TIMEOUT with its final result and adds "
                + "'(received after wait timeout)' to message.");
        notes.add("status enum: SUCCESS = callback handleCode 200; FAILED = callback handleCode 500 (or another "
                + "non-200 code), or /run transport/HTTP/JSON failure; TIMEOUT = no callback within waitMs or "
                + "callback handleCode 502 (wait-timeout TIMEOUT can still be updated by a late callback); "
                + "NO_EXECUTOR = no alive executor for appName at trigger time; REJECTED = executor /run returned "
                + "a non-200 Response, including an unknown jobHandler; RUNNING = executor accepted the trigger "
                + "and no callback has arrived yet.");
        notes.add("Trigger results: NO_EXECUTOR, REJECTED, FAILED and TIMEOUT are returned as HTTP 200 with a "
                + "record, not as an HTTP error. Unknown jobHandler is reported by the executor (usually "
                + "REJECTED with the executor message). Bad trigger input (missing appName/jobHandler, invalid "
                + "JSON) returns HTTP 400 {\"error\":\"bad_request\",\"message\":\"...\"}.");
        notes.add("Records: GET /records returns newest first; limit defaults to 50, limit<=0 yields [], and "
                + "limit is capped by max-records (default 200, oldest evicted first). status is optional and "
                + "matched case-insensitively against the enum above (an unknown status returns HTTP 400). "
                + "DELETE /records removes all records, or only records with the optional status, and returns the "
                + "removed count; it does not remove registered executors.");
        notes.add("Executors and records are memory-only and lost on restart. HTML page /pages/xxl-job-3/"
                + "index.html is for humans; use these JSON APIs for automation.");
        return notes;
    }

    private static ManagementApiView executorsApi() {
        Map<String, Object> executor = new LinkedHashMap<>();
        executor.put("appName", "my-executor");
        executor.put("address", "http://127.0.0.1:9999/");
        executor.put("alive", true);
        executor.put("registeredAt", 1767250000000L);
        executor.put("lastRegistryTime", 1767250030000L);
        executor.put("ageMs", 1200L);
        return ManagementApiView.builder("listXxlJobExecutors", "GET", "/api/xxl-job/executors")
                .summary("List alive XXL-JOB executors")
                .description("Returns executors whose last heartbeat is within executor-timeout-seconds "
                        + "(default 90 s), sorted by appName, registration time and address. Expired executors "
                        + "are excluded (alive is always true in this list).")
                .acceptJson()
                .response("200", "Alive executor array", List.of(executor), ApiSchemas.array(executorSchema()))
                .build();
    }

    private static ManagementApiView triggerApi() {
        Map<String, Object> request = new LinkedHashMap<>();
        request.put("appName", "my-executor");
        request.put("jobHandler", "demoJobHandler");
        request.put("executorParams", "hello");
        request.put("waitMs", 3000);
        return ManagementApiView.builder("triggerXxlJob", "POST", "/api/xxl-job/trigger")
                .summary("Manually trigger one JobHandler on the first alive executor")
                .description("Selects the earliest-registered alive executor for appName (no failover to another "
                        + "executor), sends a 3.4.2 TriggerRequest to its POST /run, then waits up to waitMs for "
                        + "the callback. Returns the full trigger record object (HTTP 200) for every execution "
                        + "state including NO_EXECUTOR, REJECTED, FAILED and TIMEOUT.")
                .jsonHeaders()
                .requestBody(true, request, triggerRequestSchema())
                .response("200", "Trigger record after the wait (status may be SUCCESS, FAILED, TIMEOUT, "
                        + "NO_EXECUTOR, REJECTED or RUNNING)", successRecordExample(), recordSchema())
                .response("400", "Missing appName/jobHandler or body is not a JSON object",
                        errorExample("bad_request", "jobHandler is required"))
                .build();
    }

    private static ManagementApiView recordsApi() {
        return ManagementApiView.builder("listXxlJobRecords", "GET", "/api/xxl-job/records")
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
                        List.of(successRecordExample()), ApiSchemas.array(recordSchema()))
                .response("400", "Unknown status value",
                        errorExample("bad_request", "Unknown status: DONE; allowed: RUNNING, SUCCESS, FAILED, "
                                + "TIMEOUT, NO_EXECUTOR, REJECTED"))
                .build();
    }

    private static ManagementApiView recordApi() {
        return ManagementApiView.builder("getXxlJobRecord", "GET", "/api/xxl-job/records/{id}")
                .summary("Read one trigger record by id/logId")
                .description("The id path value is the trigger record id, which equals logId. Records evicted "
                        + "by the max-records cap are no longer found.")
                .acceptJson()
                .pathParam("id", "Trigger record id (= logId)", "1767250000001")
                .response("200", "Trigger record", successRecordExample(), recordSchema())
                .response("404", "Record not found", errorExample("not_found", "Trigger record not found: 123"))
                .build();
    }

    private static ManagementApiView deleteRecordsApi() {
        Map<String, Object> deleted = new LinkedHashMap<>();
        deleted.put("deleted", 2);
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("deleted", ApiSchemas.integer("number of removed records"));
        return ManagementApiView.builder("deleteXxlJobRecords", "DELETE", "/api/xxl-job/records")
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

    private static Map<String, Object> errorExample(String error, String message) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("error", error);
        body.put("message", message);
        return body;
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
        props.put("lastRegistryTime", ApiSchemas.integer("last heartbeart time, epoch millis"));
        props.put("ageMs", ApiSchemas.integer("milliseconds since lastRegistryTime"));
        return ApiSchemas.object(props, "appName", "address", "alive", "registeredAt",
                "lastRegistryTime", "ageMs");
    }

    private static Map<String, Object> triggerRequestSchema() {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("appName", ApiSchemas.string("target executor appName"));
        props.put("jobHandler", ApiSchemas.string("JobHandler name (alias executorHandler is also accepted)"));
        props.put("executorParams", ApiSchemas.string("parameters passed to the handler, default empty string"));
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