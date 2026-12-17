package com.aliyun.openservices.log.flink.util;

import com.aliyun.openservices.log.flink.ConfigConstants;
import com.aliyun.openservices.log.flink.model.CheckpointMode;
import com.aliyun.openservices.log.flink.source.StartingPosition;
import com.aliyun.openservices.log.http.signer.SignVersion;
import com.aliyun.openservices.log.util.Args;
import com.aliyun.openservices.log.util.NetworkUtils;
import com.aliyun.openservices.log.util.Utils;
import org.apache.flink.util.PropertiesUtil;

import java.util.Properties;

public final class LogUtil {

    private LogUtil() {
    }

    public static CheckpointMode parseCheckpointMode(Properties properties) {
        final String mode = properties.getProperty(ConfigConstants.LOG_CHECKPOINT_MODE);
        if (mode == null || mode.isEmpty()) {
            return CheckpointMode.ON_CHECKPOINTS;
        }
        return CheckpointMode.fromString(mode);
    }

    public static long getDiscoveryIntervalMs(Properties props) {
        return PropertiesUtil.getLong(props,
                ConfigConstants.LOG_SHARDS_DISCOVERY_INTERVAL_MILLIS,
                Consts.DEFAULT_SHARDS_DISCOVERY_INTERVAL_MILLIS);
    }

    public static long getCommitIntervalMs(Properties props) {
        return PropertiesUtil.getLong(props,
                ConfigConstants.LOG_COMMIT_INTERVAL_MILLIS,
                Consts.DEFAULT_COMMIT_INTERVAL_MILLIS);
    }

    public static int getNumberPerFetch(Properties properties) {
        return PropertiesUtil.getInt(properties,
                ConfigConstants.LOG_MAX_NUMBER_PER_FETCH,
                Consts.DEFAULT_NUMBER_PER_FETCH);
    }

    public static long getFetchIntervalMillis(Properties properties) {
        return PropertiesUtil.getLong(properties,
                ConfigConstants.LOG_FETCH_DATA_INTERVAL_MILLIS,
                Consts.DEFAULT_FETCH_INTERVAL_MILLIS);
    }

    public static String getDefaultPosition(Properties properties) {
        final String val = properties.getProperty(ConfigConstants.LOG_CONSUMER_DEFAULT_POSITION);
        return val != null && !val.isEmpty() ? val : Consts.LOG_BEGIN_CURSOR;
    }

    /**
     * Parses and validates {@link ConfigConstants#STOP_TIME} and checks compatibility with
     * {@link ConfigConstants#LOG_CONSUMER_BEGIN_POSITION}.
     *
     * <p>Bounded consumption only supports historical Unix timestamps in seconds ({@code <= current time}),
     * and only supports {@link StartingPosition#EARLIEST} or {@link StartingPosition#TIMESTAMP}
     * ({@code <= stop.time}).
     *
     * @param properties connector configuration properties
     * @return validated stop time in Unix seconds, or {@code null} when unbounded
     */
    public static Integer parseAndValidateStopTime(Properties properties) {
        return parseAndValidateStopTime(properties, true);
    }

    /**
     * Parses and validates {@link ConfigConstants#STOP_TIME} and starting position compatibility.
     *
     * @param properties      connector configuration properties
     * @param checkNotFuture  whether to reject timestamps greater than local wall-clock time
     *                        (enabled on client/source construction; disabled on JM enumerator
     *                        construction to avoid client/JM clock-skew failures)
     * @return validated stop time in Unix seconds, or {@code null} when unbounded
     */
    public static Integer parseAndValidateStopTime(Properties properties, boolean checkNotFuture) {
        if (properties == null) {
            return null;
        }
        Integer stopTimeSec = checkNotFuture
                ? parseAndValidateStopTime(
                        properties.getProperty(ConfigConstants.STOP_TIME),
                        System.currentTimeMillis() / 1000L)
                : parseAndValidateStopTime(
                        properties.getProperty(ConfigConstants.STOP_TIME),
                        Long.MAX_VALUE);
        if (stopTimeSec == null) {
            return null;
        }
        String beginPosStr = properties.getProperty(
                ConfigConstants.LOG_CONSUMER_BEGIN_POSITION, Consts.LOG_BEGIN_CURSOR);
        StartingPosition startingPosition = StartingPosition.fromString(beginPosStr);
        if (startingPosition == StartingPosition.LATEST || startingPosition == StartingPosition.CHECKPOINT) {
            throw new IllegalArgumentException(
                    "StartingPosition." + startingPosition.name() + " cannot be used with bounded "
                            + ConfigConstants.STOP_TIME + " (" + stopTimeSec
                            + "). Bounded mode only supports EARLIEST or a historical timestamp <= "
                            + ConfigConstants.STOP_TIME + ".");
        }
        if (startingPosition == StartingPosition.TIMESTAMP) {
            int startTimeSec;
            try {
                startTimeSec = Integer.parseInt(beginPosStr.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid starting timestamp: " + beginPosStr, e);
            }
            if (startTimeSec > stopTimeSec) {
                throw new IllegalArgumentException(
                        "Starting timestamp (" + startTimeSec + ") must not be greater than "
                                + ConfigConstants.STOP_TIME + " (" + stopTimeSec + ").");
            }
        }
        return stopTimeSec;
    }

    public static Integer parseAndValidateStopTime(String stopTime, long nowSeconds) {
        if (stopTime == null || stopTime.trim().isEmpty()) {
            return null;
        }
        int stopTimeSec;
        try {
            stopTimeSec = Integer.parseInt(stopTime.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Invalid " + ConfigConstants.STOP_TIME + ": " + stopTime
                            + ". Expected a historical Unix timestamp in seconds.", e);
        }
        if (stopTimeSec <= 0) {
            throw new IllegalArgumentException(
                    "Invalid " + ConfigConstants.STOP_TIME + ": " + stopTime
                            + ". Expected a positive historical Unix timestamp in seconds.");
        }
        if (stopTimeSec > nowSeconds) {
            throw new IllegalArgumentException(
                    "Invalid " + ConfigConstants.STOP_TIME + ": " + stopTime
                            + ". Bounded consumption only supports historical Unix timestamps in seconds (<= "
                            + nowSeconds + ").");
        }
        return stopTimeSec;
    }

    public static SignVersion parseSignVersion(String signVersion) {
        for (SignVersion version : SignVersion.values()) {
            if (version.name().equalsIgnoreCase(signVersion)) {
                return version;
            }
        }
        return SignVersion.V1; // default v1
    }

    /**
     * Validates an SLS endpoint using the same rules as the pinned SLS SDK.
     *
     * @param endpoint SLS endpoint
     */
    public static void validateEndpoint(String endpoint) {
        Args.notNullOrEmpty(endpoint, "endpoint");
        String normalizedEndpoint = endpoint.trim();
        String hostName;
        if (normalizedEndpoint.startsWith("http://")) {
            hostName = normalizedEndpoint.substring("http://".length());
        } else if (normalizedEndpoint.startsWith("https://")) {
            hostName = normalizedEndpoint.substring("https://".length());
        } else {
            hostName = normalizedEndpoint;
        }
        hostName = Utils.normalizeHostName(hostName);
        if (hostName == null) {
            throw new IllegalArgumentException("Invalid endpoint:" + normalizedEndpoint);
        }
        if (NetworkUtils.isIPAddr(hostName)) {
            throw new IllegalArgumentException("The ip address is not supported");
        }
    }
}
