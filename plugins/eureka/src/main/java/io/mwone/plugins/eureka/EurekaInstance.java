package io.mwone.plugins.eureka;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * Mutable internal representation of a Eureka {@code InstanceInfo}. Fields mirror the wire
 * format of eureka-client 2.x (JSON field names and XML element names).
 */
final class EurekaInstance {

    static final Set<String> STATUSES = Set.of("UP", "DOWN", "STARTING", "OUT_OF_SERVICE", "UNKNOWN");

    String instanceId;
    String hostName;
    String app;
    String ipAddr;
    String sid = "na";
    String status = "UP";
    String overriddenStatus = "UNKNOWN";
    int port = 7001;
    boolean portEnabled = true;
    int securePort = 7002;
    boolean securePortEnabled = false;
    int countryId = 1;
    String dataCenterName = "MyOwn";
    String dataCenterClass;
    final Map<String, String> dataCenterMetadata = new LinkedHashMap<>();
    LeaseInfo leaseInfo = new LeaseInfo();
    final Map<String, String> metadata = new LinkedHashMap<>();
    String appGroupName;
    String homePageUrl;
    String statusPageUrl;
    String healthCheckUrl;
    String secureHealthCheckUrl;
    String vipAddress;
    String secureVipAddress;
    String isCoordinatingDiscoveryServer = "false";
    long lastUpdatedTimestamp;
    long lastDirtyTimestamp;
    String actionType;
    String asgName;

    /** Server-side bookkeeping (not part of the wire format). */
    long lastRenewalAt;
    long registeredAt;
    long serviceUpAt;

    EurekaInstance copy() {
        EurekaInstance copy = new EurekaInstance();
        copy.instanceId = instanceId;
        copy.hostName = hostName;
        copy.app = app;
        copy.ipAddr = ipAddr;
        copy.sid = sid;
        copy.status = status;
        copy.overriddenStatus = overriddenStatus;
        copy.port = port;
        copy.portEnabled = portEnabled;
        copy.securePort = securePort;
        copy.securePortEnabled = securePortEnabled;
        copy.countryId = countryId;
        copy.dataCenterName = dataCenterName;
        copy.dataCenterClass = dataCenterClass;
        copy.dataCenterMetadata.putAll(dataCenterMetadata);
        copy.leaseInfo = leaseInfo.copy();
        copy.metadata.putAll(metadata);
        copy.appGroupName = appGroupName;
        copy.homePageUrl = homePageUrl;
        copy.statusPageUrl = statusPageUrl;
        copy.healthCheckUrl = healthCheckUrl;
        copy.secureHealthCheckUrl = secureHealthCheckUrl;
        copy.vipAddress = vipAddress;
        copy.secureVipAddress = secureVipAddress;
        copy.isCoordinatingDiscoveryServer = isCoordinatingDiscoveryServer;
        copy.lastUpdatedTimestamp = lastUpdatedTimestamp;
        copy.lastDirtyTimestamp = lastDirtyTimestamp;
        copy.actionType = actionType;
        copy.asgName = asgName;
        copy.lastRenewalAt = lastRenewalAt;
        copy.registeredAt = registeredAt;
        copy.serviceUpAt = serviceUpAt;
        return copy;
    }

    boolean isAmazonDataCenter() {
        return "Amazon".equalsIgnoreCase(dataCenterName);
    }

    static final class LeaseInfo {

        int renewalIntervalInSecs = 30;
        int durationInSecs = 90;
        long registrationTimestamp;
        long lastRenewalTimestamp;
        long evictionTimestamp;
        long serviceUpTimestamp;

        LeaseInfo copy() {
            LeaseInfo copy = new LeaseInfo();
            copy.renewalIntervalInSecs = renewalIntervalInSecs;
            copy.durationInSecs = durationInSecs;
            copy.registrationTimestamp = registrationTimestamp;
            copy.lastRenewalTimestamp = lastRenewalTimestamp;
            copy.evictionTimestamp = evictionTimestamp;
            copy.serviceUpTimestamp = serviceUpTimestamp;
            return copy;
        }
    }
}
