package com.aliyun.openservices.log.flink.source.enumerator;

import com.aliyun.openservices.log.common.Shard;
import com.aliyun.openservices.log.flink.ConfigConstants;
import com.aliyun.openservices.log.flink.auth.LogCredentialsProviderFactory;
import com.aliyun.openservices.log.flink.auth.StaticCredentialsProviderFactory;
import com.aliyun.openservices.log.flink.model.LogstoreShardMeta;
import com.aliyun.openservices.log.flink.source.StartingPosition;
import com.aliyun.openservices.log.flink.source.enumerator.assigner.ModuloSplitAssigner;
import com.aliyun.openservices.log.flink.source.event.ShardReadOnlyEvent;
import com.aliyun.openservices.log.flink.source.split.AliyunLogSourceSplit;
import com.aliyun.openservices.log.flink.util.Consts;
import com.aliyun.openservices.log.flink.util.LogClientProxy;
import com.aliyun.openservices.log.flink.util.LogUtil;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.api.connector.source.SplitsAssignment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Enumerator for Aliyun Log Source that discovers shards and assigns them to readers.
 */
public class AliyunLogSourceEnumerator implements SplitEnumerator<AliyunLogSourceSplit, AliyunLogSourceEnumState> {
    private static final Logger LOG = LoggerFactory.getLogger(AliyunLogSourceEnumerator.class);

    private final SplitEnumeratorContext<AliyunLogSourceSplit> context;
    private final String project;
    private final String logstore;
    private final LogCredentialsProviderFactory credentialsProviderFactory;
    private final Properties configProps;
    private LogClientProxy logClient;
    private final AliyunLogSplitAssigner splitAssigner;
    private final String consumerGroup;
    private final StartingPosition startingPosition;
    private final StartingPosition defaultPosition;
    private final String timestampPosition;
    private final long discoveryIntervalMs;
    private final Integer stopTimeSec;
    private final boolean bounded;

    // Track assigned splits per reader
    private final Map<Integer, Set<AliyunLogSourceSplit>> assignedSplits = new HashMap<>();
    // Track all discovered splits (read by async discovery thread to skip already-discovered shards)
    private final Map<String, AliyunLogSourceSplit> discoveredSplits = new ConcurrentHashMap<>();
    // Track splits already known to be read-only (read by async discovery thread to detect RW -> RO transitions)
    private final Set<String> readOnlySplitIds = ConcurrentHashMap.newKeySet();
    // Track readers that have already received NoMoreSplitsEvent in bounded mode
    private final Set<Integer> noMoreSplitsSignaledReaders = new HashSet<>();
    // Splits returned by a failed subtask in bounded mode, handed back directly when that subtask restarts
    private final Map<Integer, List<AliyunLogSourceSplit>> returnedSplitsBySubtask = new HashMap<>();
    private boolean initialDiscoveryCompleted = false;
    private boolean consumerGroupCreated = false;
    private final SplitAssignerContext splitAssignerContext;

    public AliyunLogSourceEnumerator(
            SplitEnumeratorContext<AliyunLogSourceSplit> context,
            String project,
            String logstore,
            String accessKeyId,
            String accessKey,
            Properties configProps,
            AliyunLogSplitAssigner splitAssigner,
            @Nullable AliyunLogSourceEnumState checkpoint) {
        this(context,
                project,
                logstore,
                new StaticCredentialsProviderFactory(accessKeyId, accessKey),
                configProps,
                splitAssigner,
                checkpoint);
    }

    public AliyunLogSourceEnumerator(
            SplitEnumeratorContext<AliyunLogSourceSplit> context,
            String project,
            String logstore,
            LogCredentialsProviderFactory credentialsProviderFactory,
            Properties configProps,
            AliyunLogSplitAssigner splitAssigner,
            @Nullable AliyunLogSourceEnumState checkpoint) {
        this.context = context;
        this.project = project;
        this.logstore = logstore;
        if (credentialsProviderFactory == null) {
            throw new IllegalArgumentException("CredentialsProviderFactory must not be null");
        }
        this.credentialsProviderFactory = credentialsProviderFactory;
        this.configProps = configProps;
        this.splitAssigner = splitAssigner != null ? splitAssigner : new ModuloSplitAssigner();
        this.consumerGroup = configProps.getProperty(ConfigConstants.LOG_CONSUMERGROUP);
        String initialPositionStr = configProps.getProperty(ConfigConstants.LOG_CONSUMER_BEGIN_POSITION, Consts.LOG_BEGIN_CURSOR);
        this.startingPosition = StartingPosition.fromString(initialPositionStr);
        String defaultPositionStr = LogUtil.getDefaultPosition(configProps);
        this.defaultPosition = defaultPositionStr != null ? StartingPosition.fromString(defaultPositionStr) : StartingPosition.EARLIEST;
        // If starting position is TIMESTAMP, extract the timestamp value
        if (this.startingPosition == StartingPosition.TIMESTAMP) {
            try {
                this.timestampPosition = initialPositionStr;
            } catch (Exception e) {
                throw new IllegalArgumentException("Invalid timestamp position: " + initialPositionStr, e);
            }
        } else {
            this.timestampPosition = null;
        }
        this.discoveryIntervalMs = LogUtil.getDiscoveryIntervalMs(configProps);
        // AliyunLogSource already validates stop.time <= client wall-clock time; skip wall-clock
        // re-check on JM to avoid spurious failures from small client/JM clock skew.
        this.stopTimeSec = LogUtil.parseAndValidateStopTime(configProps, false);
        this.bounded = this.stopTimeSec != null;

        // Restore state from checkpoint if available
        if (checkpoint != null) {
            LOG.info("Restoring enumerator state from checkpoint");
            // Restore assigned splits
            Map<Integer, Set<AliyunLogSourceSplit>> checkpointAssignedSplits = checkpoint.getAssignedSplits();
            if (checkpointAssignedSplits != null) {
                for (Map.Entry<Integer, Set<AliyunLogSourceSplit>> entry : checkpointAssignedSplits.entrySet()) {
                    assignedSplits.put(entry.getKey(), new HashSet<>(entry.getValue()));
                }
                LOG.info("Restored {} assigned split groups from checkpoint", checkpointAssignedSplits.size());
            }

            // Restore discovered splits (both assigned and pending)
            Map<String, AliyunLogSourceSplit> checkpointPendingSplits = checkpoint.getPendingSplits();
            if (checkpointPendingSplits != null) {
                for (AliyunLogSourceSplit split : checkpointPendingSplits.values()) {
                    discoveredSplits.put(split.splitId(), split);
                }
                LOG.info("Restored {} pending splits from checkpoint", checkpointPendingSplits.size());
            }

            // Also add all assigned splits to discovered splits
            for (Set<AliyunLogSourceSplit> splits : assignedSplits.values()) {
                for (AliyunLogSourceSplit split : splits) {
                    discoveredSplits.put(split.splitId(), split);
                }
            }
            for (AliyunLogSourceSplit split : discoveredSplits.values()) {
                if (split.isReadOnly()) {
                    readOnlySplitIds.add(split.splitId());
                }
            }
            LOG.info("Total discovered splits after restore: {}", discoveredSplits.size());
            if (!discoveredSplits.isEmpty()) {
                this.initialDiscoveryCompleted = true;
            }
        }
        this.splitAssignerContext = new SplitAssignerContext(context, assignedSplits);
    }

    @Override
    public void start() {
        LOG.info("Starting AliyunLogSourceEnumerator");
        this.logClient = LogClientProxy.makeClient(
                configProps,
                credentialsProviderFactory,
                context.currentParallelism());
        createConsumerGroupIfConfigured();
        // If we restored from checkpoint, already-assigned splits are restored directly by
        // SourceReaders from Flink operator state with their latest cursors; only pending
        // (unassigned) splits should be assigned by the enumerator.
        if (!discoveredSplits.isEmpty()) {
            LOG.info("Restored state detected: {} assigned split groups, {} discovered splits. Assigning pending splits only.",
                    assignedSplits.size(), discoveredSplits.size());
            initialDiscoveryCompleted = true;
            assignPendingSplits();
        } else {
            // Fresh start - discover and assign splits
            discoverAndAssignSplits();
        }

        if (bounded) {
            LOG.info("Bounded mode enabled with stop.time={} (Unix seconds); periodic shard discovery is disabled.",
                    stopTimeSec);
            signalNoMoreSplitsToRegisteredReaders();
        } else {
            schedulePeriodicDiscovery();
        }
    }

    @Override
    public void handleSplitRequest(int subtaskId, @Nullable String requesterHostname) {
        LOG.info("Received split request from subtask {}", subtaskId);
        // Assign any pending splits to this reader
        assignPendingSplitsToReader(subtaskId);
        if (bounded && initialDiscoveryCompleted) {
            signalNoMoreSplitsIfNeeded(subtaskId);
        }
    }

    @Override
    public void addSplitsBack(List<AliyunLogSourceSplit> splits, int subtaskId) {
        LOG.info("Adding {} splits back from subtask {}", splits.size(), subtaskId);
        noMoreSplitsSignaledReaders.remove(subtaskId);
        // Remove from all assigned split sets so redistributed splits are also cleanly unassigned
        for (AliyunLogSourceSplit split : splits) {
            for (Set<AliyunLogSourceSplit> assigned : assignedSplits.values()) {
                assigned.remove(split);
            }
            AliyunLogSourceSplit existing = discoveredSplits.get(split.splitId());
            if (existing != null && existing.isReadOnly() && !split.isReadOnly()) {
                split.setReadOnly(true);
                split.getShardMeta().setShardStatus(Consts.READONLY_SHARD_STATUS);
            }
            if (split.isReadOnly()) {
                readOnlySplitIds.add(split.splitId());
            }
            discoveredSplits.put(split.splitId(), split);
        }
        if (bounded && !splits.isEmpty()) {
            returnedSplitsBySubtask.computeIfAbsent(subtaskId, k -> new ArrayList<>()).addAll(splits);
            if (context.registeredReaders().containsKey(subtaskId)) {
                assignReturnedSplitsToReader(subtaskId);
            }
        }
        // Try to reassign
        assignPendingSplits();
    }

    @Override
    public void addReader(int subtaskId) {
        LOG.info("Adding reader {}", subtaskId);
        noMoreSplitsSignaledReaders.remove(subtaskId);
        assignedSplits.putIfAbsent(subtaskId, new HashSet<>());
        // In bounded mode, directly hand back splits returned by this subtask on local failover
        // so rescale + partial failover cannot orphan splits whose assigner mapping differs
        assignReturnedSplitsToReader(subtaskId);
        // Assign any pending splits to this new reader
        assignPendingSplitsToReader(subtaskId);
        // Notify reader about any splits already known to be read-only so restored readers can finish draining them
        notifyReaderOfKnownReadOnlySplits(subtaskId);
        if (bounded && initialDiscoveryCompleted) {
            signalNoMoreSplitsIfNeeded(subtaskId);
        }
    }

    @Override
    public AliyunLogSourceEnumState snapshotState(long checkpointId) throws Exception {
        LOG.debug("Snapshotting enumerator state at checkpoint {}", checkpointId);
        Map<String, AliyunLogSourceSplit> pendingSplits = new HashMap<>();
        for (AliyunLogSourceSplit split : discoveredSplits.values()) {
            boolean isAssigned = false;
            for (Set<AliyunLogSourceSplit> assigned : assignedSplits.values()) {
                if (assigned.contains(split)) {
                    isAssigned = true;
                    break;
                }
            }
            if (!isAssigned) {
                pendingSplits.put(split.splitId(), split);
            }
        }
        return new AliyunLogSourceEnumState(assignedSplits, pendingSplits);
    }

    @Override
    public void close() throws IOException {
        LOG.info("Closing AliyunLogSourceEnumerator");
        if (logClient != null) {
            logClient.close();
        }
    }

    private void schedulePeriodicDiscovery() {
        context.callAsync(
                this::discoverSplits,
                (discoveryResult, throwable) -> {
                    if (throwable != null) {
                        LOG.error("Error during periodic shard discovery", throwable);
                        return;
                    }
                    handleDiscoveryResult(discoveryResult);
                },
                discoveryIntervalMs,
                discoveryIntervalMs);
    }

    void discoverAndAssignSplits() {
        try {
            handleDiscoveryResult(discoverSplits());
            initialDiscoveryCompleted = true;
            if (bounded) {
                signalNoMoreSplitsToRegisteredReaders();
            }
        } catch (Exception e) {
            LOG.error("Failed to discover Aliyun Log shards for project {} and logstore {}.",
                    project, logstore, e);
            throw new RuntimeException("Failed to discover Aliyun Log shards for project "
                    + project + " and logstore " + logstore + ".", e);
        }
    }

    void setLogClientForTesting(LogClientProxy logClient) {
        this.logClient = logClient;
    }

    private DiscoveryResult discoverSplits() throws Exception {
        LOG.info("Starting shard discovery for project={}, logstore={}", project, logstore);
        ShardDiscoveryResult shardDiscovery = discoverShards();
        LOG.info("Discovered {} new shards and {} newly read-only shards",
                shardDiscovery.newShards.size(), shardDiscovery.newlyReadOnlySplitIds.size());

        List<AliyunLogSourceSplit> newSplits = createSplitsForShards(shardDiscovery.newShards);
        LOG.info("Created {} splits from shards", newSplits.size());
        return new DiscoveryResult(newSplits, shardDiscovery.newlyReadOnlySplitIds);
    }

    private void handleDiscoveryResult(DiscoveryResult discoveryResult) {
        if (discoveryResult == null) {
            return;
        }
        int newSplitCount = 0;
        for (AliyunLogSourceSplit split : discoveryResult.newSplits) {
            if (!discoveredSplits.containsKey(split.splitId())) {
                LOG.info("Discovered new shard: {} (shardId: {}, cursor: {})",
                        split.splitId(), split.getShardId(), split.getNextCursor());
                discoveredSplits.put(split.splitId(), split);
                if (split.isReadOnly()) {
                    readOnlySplitIds.add(split.splitId());
                }
                newSplitCount++;
            }
        }

        Set<String> transitionedToReadOnly = new HashSet<>();
        for (String splitId : discoveryResult.newlyReadOnlySplitIds) {
            AliyunLogSourceSplit existing = discoveredSplits.get(splitId);
            if (existing != null && readOnlySplitIds.add(splitId)) {
                existing.setReadOnly(true);
                existing.getShardMeta().setShardStatus(Consts.READONLY_SHARD_STATUS);
                transitionedToReadOnly.add(splitId);
                LOG.info("Shard {} transitioned to read-only", splitId);
            }
        }

        if (!transitionedToReadOnly.isEmpty()) {
            ShardReadOnlyEvent event = new ShardReadOnlyEvent(transitionedToReadOnly);
            for (Integer readerId : context.registeredReaders().keySet()) {
                context.sendEventToSourceReader(readerId, event);
            }
        }

        if (newSplitCount > 0) {
            LOG.info("Added {} new splits, total discovered splits: {}", newSplitCount, discoveredSplits.size());
            assignPendingSplits();
        }
    }

    private void notifyReaderOfKnownReadOnlySplits(int subtaskId) {
        if (readOnlySplitIds.isEmpty()) {
            return;
        }
        context.sendEventToSourceReader(subtaskId, new ShardReadOnlyEvent(readOnlySplitIds));
    }

    private ShardDiscoveryResult discoverShards() throws Exception {
        createConsumerGroupIfConfigured();

        List<LogstoreShardMeta> shardMetas = new ArrayList<>();
        Set<String> newlyReadOnlySplitIds = new HashSet<>();
        LOG.debug("Listing shards for project={}, logstore={}", project, logstore);
        List<Shard> shards = logClient.listShards(project, logstore);
        LOG.debug("Found {} shards from API", shards.size());

        for (Shard shard : shards) {
            LogstoreShardMeta shardMeta = new LogstoreShardMeta(
                    logstore, shard.getShardId(), shard.getStatus());

            if (discoveredSplits.containsKey(shardMeta.getId())) {
                if (shardMeta.isReadOnly() && !readOnlySplitIds.contains(shardMeta.getId())) {
                    newlyReadOnlySplitIds.add(shardMeta.getId());
                    LOG.debug("Detected existing shard {} transitioned to read-only", shardMeta.getId());
                } else {
                    LOG.debug("Shard {} already discovered, skipping metadata fetch", shardMeta.getId());
                }
                continue;
            }

            shardMetas.add(shardMeta);
            LOG.debug("Added shard meta: shardId={}, status={}, readOnly={}",
                    shard.getShardId(), shard.getStatus(), shardMeta.isReadOnly());
        }

        return new ShardDiscoveryResult(shardMetas, newlyReadOnlySplitIds);
    }

    private static final class ShardDiscoveryResult {
        final List<LogstoreShardMeta> newShards;
        final Set<String> newlyReadOnlySplitIds;

        ShardDiscoveryResult(List<LogstoreShardMeta> newShards, Set<String> newlyReadOnlySplitIds) {
            this.newShards = newShards;
            this.newlyReadOnlySplitIds = newlyReadOnlySplitIds;
        }
    }

    private static final class DiscoveryResult {
        final List<AliyunLogSourceSplit> newSplits;
        final Set<String> newlyReadOnlySplitIds;

        DiscoveryResult(List<AliyunLogSourceSplit> newSplits, Set<String> newlyReadOnlySplitIds) {
            this.newSplits = newSplits;
            this.newlyReadOnlySplitIds = newlyReadOnlySplitIds;
        }
    }

    private List<AliyunLogSourceSplit> createSplitsForShards(List<LogstoreShardMeta> shards) throws Exception {
        List<AliyunLogSourceSplit> splits = new ArrayList<>();
        LOG.debug("Creating splits for {} shards", shards.size());

        for (LogstoreShardMeta shardMeta : shards) {
            String splitId = shardMeta.getId();
            if (discoveredSplits.containsKey(splitId)) {
                LOG.debug("Split {} already discovered, skipping initial cursor fetch", splitId);
                continue;
            }

            LOG.debug("Creating split candidate: {}, fetching cursors", splitId);
            String initialCursor = getInitialCursor(shardMeta);
            if (initialCursor == null) {
                LOG.warn("Could not get initial cursor for shard {}, skipping", shardMeta.getId());
                continue;
            }
            LOG.debug("Got initial cursor for shard {}: {}", shardMeta.getId(), initialCursor);

            // Get stop cursor only for new splits
            String stopCursor = getStopCursor(shardMeta);
            if (stopCursor != null) {
                LOG.debug("Got stop cursor for shard {}: {}", shardMeta.getId(), stopCursor);
            }

            AliyunLogSourceSplit split = new AliyunLogSourceSplit(shardMeta, initialCursor, stopCursor);
            LOG.debug("Created split {} for shard {} with cursor: {}", split.splitId(), shardMeta.getId(), initialCursor);
            splits.add(split);
        }

        LOG.info("Created {} new splits from {} shards", splits.size(), shards.size());
        return splits;
    }

    private String getInitialCursor(LogstoreShardMeta shardMeta) throws Exception {
        // Check if we have a checkpoint from server-side
        if (startingPosition == StartingPosition.CHECKPOINT) {
            if (consumerGroup != null && !consumerGroup.isEmpty()) {
                String checkpoint = logClient.fetchCheckpoint(
                        project, shardMeta.getLogstore(), consumerGroup, shardMeta.getShardId());
                if (checkpoint != null && !checkpoint.isEmpty()) {
                    LOG.info("Restored cursor from server-side checkpoint for shard {}: {}", shardMeta.getId(), checkpoint);
                    return checkpoint;
                }
            }
            // Fallback to default position
            LOG.info("No server-side checkpoint found for shard {}, using default position: {}", shardMeta.getId(), defaultPosition);
            return getCursorForPosition(shardMeta, defaultPosition);
        }

        return getCursorForPosition(shardMeta, startingPosition);
    }

    private String getCursorForPosition(LogstoreShardMeta shardMeta, StartingPosition position) throws Exception {
        LOG.debug("Getting cursor for shard {} with position {}", shardMeta.getId(), position);
        switch (position) {
            case EARLIEST:
                String beginCursor = logClient.getBeginCursor(project, shardMeta.getLogstore(), shardMeta.getShardId());
                LOG.debug("Got EARLIEST cursor for shard {}: {}", shardMeta.getId(), beginCursor);
                return beginCursor;
            case LATEST:
                String endCursor = logClient.getEndCursor(project, shardMeta.getLogstore(), shardMeta.getShardId());
                LOG.debug("Got LATEST cursor for shard {}: {}", shardMeta.getId(), endCursor);
                return endCursor;
            case TIMESTAMP:
                if (timestampPosition == null) {
                    throw new RuntimeException("Timestamp position specified but no timestamp value provided");
                }
                try {
                    int timestamp = Integer.parseInt(timestampPosition);
                    String timestampCursor = logClient.getCursorAtTimestamp(project, shardMeta.getLogstore(), shardMeta.getShardId(), timestamp);
                    LOG.debug("Got TIMESTAMP cursor for shard {} at {}: {}", shardMeta.getId(), timestamp, timestampCursor);
                    return timestampCursor;
                } catch (NumberFormatException e) {
                    throw new RuntimeException("Invalid timestamp: " + timestampPosition, e);
                }
            case CHECKPOINT:
                // This should not happen here, but handle it gracefully
                if (consumerGroup != null && !consumerGroup.isEmpty()) {
                    String checkpoint = logClient.fetchCheckpoint(
                            project, shardMeta.getLogstore(), consumerGroup, shardMeta.getShardId());
                    if (checkpoint != null && !checkpoint.isEmpty()) {
                        LOG.debug("Got CHECKPOINT cursor for shard {}: {}", shardMeta.getId(), checkpoint);
                        return checkpoint;
                    }
                }
                LOG.debug("No checkpoint found for shard {}, using default position: {}", shardMeta.getId(), defaultPosition);
                return getCursorForPosition(shardMeta, defaultPosition);
            default:
                throw new RuntimeException("Unknown starting position: " + position);
        }
    }

    private String getStopCursor(LogstoreShardMeta shardMeta) throws Exception {
        if (stopTimeSec != null) {
            return logClient.getCursorAtTimestamp(
                    project, shardMeta.getLogstore(), shardMeta.getShardId(), stopTimeSec);
        }
        return null;
    }

    private void signalNoMoreSplitsToRegisteredReaders() {
        for (Integer readerId : context.registeredReaders().keySet()) {
            signalNoMoreSplitsIfNeeded(readerId);
        }
    }

    private void signalNoMoreSplitsIfNeeded(int subtaskId) {
        if (noMoreSplitsSignaledReaders.add(subtaskId)) {
            LOG.info("Signaling no more splits to reader {} in bounded mode (stop.time={})",
                    subtaskId, stopTimeSec);
            context.signalNoMoreSplits(subtaskId);
        }
    }

    private void assignReturnedSplitsToReader(int readerId) {
        List<AliyunLogSourceSplit> returned = returnedSplitsBySubtask.remove(readerId);
        if (returned == null || returned.isEmpty()) {
            return;
        }
        Set<AliyunLogSourceSplit> readerSplits = assignedSplits.computeIfAbsent(readerId, k -> new HashSet<>());
        List<AliyunLogSourceSplit> toAssign = new ArrayList<>(returned.size());
        for (AliyunLogSourceSplit split : returned) {
            boolean alreadyAssigned = false;
            for (Set<AliyunLogSourceSplit> assigned : assignedSplits.values()) {
                if (assigned.contains(split)) {
                    alreadyAssigned = true;
                    break;
                }
            }
            if (!alreadyAssigned) {
                toAssign.add(split);
            }
        }
        if (!toAssign.isEmpty()) {
            LOG.info("Reassigning {} returned splits directly to reader {}: {}", toAssign.size(), readerId,
                    toAssign.stream().map(AliyunLogSourceSplit::splitId).collect(java.util.stream.Collectors.toList()));
            readerSplits.addAll(toAssign);
            context.assignSplits(new SplitsAssignment<>(Collections.singletonMap(readerId, toAssign)));
        }
    }

    private void assignPendingSplits() {
        LOG.debug("Assigning pending splits to {} registered readers", context.registeredReaders().size());
        for (Integer readerId : context.registeredReaders().keySet()) {
            if (!noMoreSplitsSignaledReaders.contains(readerId)) {
                assignPendingSplitsToReader(readerId);
            }
        }
    }

    private void assignPendingSplitsToReader(int readerId) {
        int totalReaders = context.currentParallelism();
        Set<AliyunLogSourceSplit> readerSplits = assignedSplits.computeIfAbsent(readerId, k -> new HashSet<>());

        LOG.debug("Assigning pending splits to reader {} (totalReaders: {}, already assigned: {})",
                readerId, totalReaders, readerSplits.size());

        List<AliyunLogSourceSplit> splitsToAssign = new ArrayList<>();
        for (AliyunLogSourceSplit split : discoveredSplits.values()) {
            // Check if already assigned
            boolean alreadyAssigned = false;
            for (Set<AliyunLogSourceSplit> assigned : assignedSplits.values()) {
                if (assigned.contains(split)) {
                    alreadyAssigned = true;
                    break;
                }
            }

            if (!alreadyAssigned) {
                splitsToAssign.add(split);
            } else {
                LOG.debug("Split {} already assigned, skipping", split.splitId());
            }
        }
        // Check if this split should be assigned to this reader
        List<AliyunLogSourceSplit> assignToReaders = splitAssigner.assign(splitsToAssign, readerId, splitAssignerContext);
        if (!assignToReaders.isEmpty()) {
            LOG.info("Assigning {} splits to reader {}: {}", assignToReaders.size(), readerId,
                    assignToReaders.stream().map(AliyunLogSourceSplit::splitId).collect(java.util.stream.Collectors.toList()));
            readerSplits.addAll(assignToReaders);
            context.assignSplits(new SplitsAssignment<>(Collections.singletonMap(readerId, assignToReaders)));
        } else {
            LOG.debug("No splits to assign to reader {}", readerId);
        }
    }

    private static class SplitAssignerContext implements AliyunLogSplitAssigner.Context {
        private final SplitEnumeratorContext<AliyunLogSourceSplit> splitEnumeratorContext;
        private final Map<Integer, Set<AliyunLogSourceSplit>> splitAssignment;

        public SplitAssignerContext(SplitEnumeratorContext<AliyunLogSourceSplit> splitEnumeratorContext,
                                    Map<Integer, Set<AliyunLogSourceSplit>> splitAssignment) {
            this.splitEnumeratorContext = splitEnumeratorContext;
            this.splitAssignment = splitAssignment;
        }

        @Override
        public Map<Integer, Set<AliyunLogSourceSplit>> getCurrentSplitAssignment() {
            return splitAssignment;
        }

        @Override
        public SplitEnumeratorContext<AliyunLogSourceSplit> getSplitEnumeratorContext() {
            return splitEnumeratorContext;
        }
    }

    private void createConsumerGroupIfNotExist() {
        if (consumerGroup == null || consumerGroup.isEmpty()) {
            return;
        }
        try {
            boolean exists = logClient.checkConsumerGroupExists(project, logstore, consumerGroup);
            if (!exists) {
                LOG.info("Creating consumer group {} for project {} and logstore {}.",
                        consumerGroup, project, logstore);
                logClient.createConsumerGroup(project, logstore, consumerGroup);
            }
        } catch (Exception e) {
            LOG.error("Failed to create or check consumer group {} for project {} and logstore {}.",
                    consumerGroup, project, logstore, e);
            throw new RuntimeException("Failed to create or check consumer group "
                    + consumerGroup + " for project " + project + " and logstore " + logstore + ".", e);
        }
    }

    private void createConsumerGroupIfConfigured() {
        if (!consumerGroupCreated && hasConsumerGroup()) {
            LOG.info("Checking consumer group {} before shard discovery.", consumerGroup);
            createConsumerGroupIfNotExist();
            consumerGroupCreated = true;
        }
    }

    static boolean hasConsumerGroup(String consumerGroup) {
        return consumerGroup != null && !consumerGroup.isEmpty();
    }

    private boolean hasConsumerGroup() {
        return hasConsumerGroup(consumerGroup);
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        // No-op for now
    }
}
