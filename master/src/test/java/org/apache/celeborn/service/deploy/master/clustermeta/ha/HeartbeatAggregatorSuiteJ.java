/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.service.deploy.master.clustermeta.ha;

import java.io.File;
import java.io.IOException;
import java.net.ServerSocket;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mockito;

import org.apache.celeborn.common.CelebornConf;
import org.apache.celeborn.common.client.MasterClient;
import org.apache.celeborn.common.exception.CelebornRuntimeException;
import org.apache.celeborn.common.meta.WorkerEventInfo;
import org.apache.celeborn.common.meta.WorkerInfo;
import org.apache.celeborn.common.meta.WorkerStatus;
import org.apache.celeborn.common.protocol.PbWorkerStatus;
import org.apache.celeborn.common.protocol.WorkerEventType;
import org.apache.celeborn.service.deploy.master.ApplicationMetricsSource;
import org.apache.celeborn.service.deploy.master.clustermeta.MetaUtil;
import org.apache.celeborn.service.deploy.master.clustermeta.ResourceProtos;

public class HeartbeatAggregatorSuiteJ {
  private static final AtomicLong CALL_ID = new AtomicLong(1_000);
  private HARaftServer ratisServer;
  private HAMasterMetaManager metaSystem;
  private ApplicationMetricsSource metricsSource;

  @Before
  public void init() throws Exception {
    // Use a 1s window (not shorter): on oversubscribed CI runners the handler calls below can
    // be scheduled far apart, and a short window would split the offers into several batches.
    start("1s", 9998);
  }

  // No timed flush: heartbeats are applied only by flush() or by a lifecycle request that drains
  // them, so the apply order is deterministic.
  private void restartWithManualFlush() throws Exception {
    shutdown();
    int port;
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    start("1h", port);
  }

  private void start(String batchInterval, int ratisPort) throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_ENABLED().key(), "true");
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_INTERVAL().key(), batchInterval);
    metricsSource = Mockito.mock(ApplicationMetricsSource.class);
    metaSystem = new HAMasterMetaManager(null, conf, null, metricsSource);
    MetaHandler handler = new MetaHandler(metaSystem);
    File tmpDir = File.createTempFile("celeborn-ratis-tmp", "for-test-only");
    tmpDir.delete();
    tmpDir.mkdirs();
    conf.set(CelebornConf.HA_MASTER_RATIS_STORAGE_DIR().key(), tmpDir.getAbsolutePath());
    String id = UUID.randomUUID().toString();
    MasterNode masterNode =
        new MasterNode.Builder().setNodeId(id).setHost("localhost").setRatisPort(ratisPort).build();
    ratisServer =
        HARaftServer.newMasterRatisServer(handler, conf, masterNode, Collections.emptyList());
    metaSystem.setRatisServer(ratisServer);
    ratisServer.start();
    waitForLeader();
  }

  private void waitForLeader() throws InterruptedException {
    // Wait for isLeaderReady(), not just isLeader(): a newly elected leader rejects writes
    // with LeaderNotReadyException until its no-op entry for the new term is committed.
    for (int i = 0; i < 100; i++) {
      if (ratisServer.isLeader()) {
        try {
          if (ratisServer
              .getServer()
              .getDivision(ratisServer.getGroupId())
              .getInfo()
              .isLeaderReady()) {
            return;
          }
        } catch (IOException e) {
          // Division not available yet; keep polling.
        }
      }
      Thread.sleep(200);
    }
    Assert.fail("Raft server did not become ready leader in time.");
  }

  @After
  public void shutdown() {
    if (metaSystem.getHeartbeatAggregator() != null) {
      metaSystem.getHeartbeatAggregator().stop();
    }
    if (ratisServer != null) {
      ratisServer.stop();
    }
  }

  @Test
  public void testBatchHeartbeatAggregation() throws Exception {
    Assert.assertNotNull(metaSystem.getHeartbeatAggregator());

    metaSystem.handleRegisterWorker(
        "host1",
        1,
        2,
        3,
        4,
        5,
        "networkLocation1",
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#1");
    Thread.sleep(2000);
    Assert.assertEquals(1, metaSystem.workersMap.size());
    long appliedIndexAfterRegister = lastAppliedIndex();

    // 4 heartbeat offers: 3 for the same worker (collapsed to the newest), 1 for an app.
    long time1 = System.currentTimeMillis();
    long time2 = time1 + 10;
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        time1,
        false,
        WorkerStatus.normalWorkerStatus(),
        UUID.randomUUID().toString() + "#2");
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        time1,
        false,
        WorkerStatus.normalWorkerStatus(),
        UUID.randomUUID().toString() + "#3");
    metaSystem.handleAppHeartbeat(
        "app-1",
        100,
        10,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        time2,
        new HashMap<>(),
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#4");
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        time2,
        false,
        WorkerStatus.normalWorkerStatus(),
        UUID.randomUUID().toString() + "#5");

    // Wait comfortably past one 1s flush window plus the blocking submit/apply.
    Thread.sleep(4000);

    // The 4 offers must have been flushed as (far) fewer raft log entries.
    long newEntries = lastAppliedIndex() - appliedIndexAfterRegister;
    Assert.assertTrue(
        "Expected heartbeats to be merged into few raft log entries, but got " + newEntries,
        newEntries >= 1 && newEntries <= 2);

    // The newest heartbeat wins.
    WorkerInfo workerInfo = metaSystem.workersMap.values().iterator().next();
    Assert.assertEquals("host1", workerInfo.host());
    Assert.assertEquals(time2, workerInfo.lastHeartbeat());
    Assert.assertEquals(Long.valueOf(time2), metaSystem.appHeartbeatTime.get("app-1"));
  }

  @Test
  public void testEmptyWindowProducesNoRaftLog() throws Exception {
    Thread.sleep(2000);
    long appliedIndex = lastAppliedIndex();
    Thread.sleep(500);
    Assert.assertEquals(appliedIndex, lastAppliedIndex());
  }

  @Test
  public void testDuplicateAppHeartbeatAccumulatesDeltas() throws Exception {
    // Duplicate heartbeats of the same app within one window are coalesced: delta counters
    // are accumulated, while snapshots (time, client gauges) keep the newest value.
    java.util.Map<String, Long> fallback1 = new HashMap<>();
    fallback1.put("shuffle-1", 1L);
    java.util.Map<String, Long> fallback2 = new HashMap<>();
    fallback2.put("shuffle-1", 2L);
    java.util.Map<String, Long> gauges1 = new HashMap<>();
    gauges1.put("gauge-1", 1L);
    java.util.Map<String, Long> gauges2 = new HashMap<>();
    gauges2.put("gauge-1", 2L);
    long time1 = System.currentTimeMillis();
    long time2 = time1 + 10;
    metaSystem.handleAppHeartbeat(
        "app-merge",
        100,
        10,
        1,
        1,
        fallback1,
        new HashMap<>(),
        time1,
        gauges1,
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#1");
    metaSystem.handleAppHeartbeat(
        "app-merge",
        200,
        20,
        2,
        3,
        fallback2,
        new HashMap<>(),
        time2,
        gauges2,
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#2");

    Thread.sleep(4000);

    Assert.assertEquals(300, metaSystem.partitionTotalWritten.sum());
    Assert.assertEquals(30, metaSystem.partitionTotalFileCount.sum());
    Assert.assertEquals(3, metaSystem.shuffleTotalCount.sum());
    Assert.assertEquals(4, metaSystem.applicationTotalCount.sum());
    Assert.assertEquals(Long.valueOf(3), metaSystem.shuffleFallbackCounts.get("shuffle-1"));
    Assert.assertEquals(Long.valueOf(time2), metaSystem.appHeartbeatTime.get("app-merge"));
  }

  @Test
  public void testReorderedClientCountersMergedByMax() throws Exception {
    // Counters are cumulative: a delayed older report (5) arriving after a newer one (8) in the
    // same window must not lower the value, and keys absent from the latest report are kept.
    Map<String, Long> counters1 = new HashMap<>();
    counters1.put("counter-a", 8L);
    counters1.put("counter-b", 3L);
    Map<String, Long> counters2 = new HashMap<>();
    counters2.put("counter-a", 5L);
    Map<String, String> labels = Collections.singletonMap("env", "test");
    long time = System.currentTimeMillis();
    for (int i = 0; i < 2; i++) {
      metaSystem.handleAppHeartbeat(
          "app-counters",
          0,
          0,
          0,
          0,
          new HashMap<>(),
          new HashMap<>(),
          time + i,
          new HashMap<>(),
          i == 0 ? counters1 : counters2,
          labels,
          UUID.randomUUID().toString() + "#" + i);
    }

    Thread.sleep(4000);

    ArgumentCaptor<Map<String, Long>> captor = ArgumentCaptor.forClass(Map.class);
    Mockito.verify(metricsSource)
        .updateApplicationMetrics(
            Mockito.eq("app-counters"), Mockito.eq(labels), Mockito.anyMap(), captor.capture());
    Map<String, Long> forwarded = captor.getValue();
    Assert.assertEquals(Long.valueOf(8), forwarded.get("counter-a"));
    Assert.assertEquals(Long.valueOf(3), forwarded.get("counter-b"));
  }

  @Test
  public void testTerminalAppHeartbeatIsCommittedBeforeReturning() throws Exception {
    Map<String, Long> counters = Collections.singletonMap("counter-a", 7L);
    Map<String, String> labels = Collections.singletonMap("env", "test");

    metaSystem.handleTerminalAppHeartbeat(
        "app-terminal",
        0,
        0,
        0,
        0,
        new HashMap<>(),
        new HashMap<>(),
        System.currentTimeMillis(),
        new HashMap<>(),
        counters,
        labels,
        UUID.randomUUID().toString() + "#1");

    Mockito.verify(metricsSource)
        .updateApplicationMetrics(
            Mockito.eq("app-terminal"), Mockito.eq(labels), Mockito.anyMap(), Mockito.eq(counters));
  }

  @Test
  public void testTerminalAppHeartbeatFailsInsteadOfBeingDroppedAfterLeaderChange()
      throws Exception {
    CelebornConf conf = new CelebornConf();
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_ENABLED().key(), "true");
    conf.set(CelebornConf.MASTER_HA_HEARTBEAT_BATCH_INTERVAL().key(), "1h");
    HARaftServer notLeader = Mockito.mock(HARaftServer.class);
    Mockito.when(notLeader.isLeader()).thenReturn(false);
    Mockito.when(notLeader.submitRequest(Mockito.any()))
        .thenThrow(new CelebornRuntimeException("not leader"));
    HAMasterMetaManager manager = new HAMasterMetaManager(null, conf, null, metricsSource);
    manager.setRatisServer(notLeader);
    try {
      Map<String, Long> counters = Collections.singletonMap("counter-a", 7L);
      Map<String, String> labels = Collections.singletonMap("env", "test");
      Assert.assertThrows(
          CelebornRuntimeException.class,
          () ->
              manager.handleTerminalAppHeartbeat(
                  "app-terminal",
                  0,
                  0,
                  0,
                  0,
                  new HashMap<>(),
                  new HashMap<>(),
                  System.currentTimeMillis(),
                  new HashMap<>(),
                  counters,
                  labels,
                  UUID.randomUUID().toString() + "#1"));
      Mockito.verify(metricsSource, Mockito.never())
          .updateApplicationMetrics(
              Mockito.eq("app-terminal"), Mockito.any(), Mockito.any(), Mockito.any());
    } finally {
      manager.getHeartbeatAggregator().stop();
    }
  }

  @Test
  public void testTerminalHeartbeatIsReplicatedBeforeAppLost() throws Exception {
    Map<String, Long> counters = Collections.singletonMap("counter-a", 7L);
    Map<String, String> labels = Collections.singletonMap("env", "test");
    String appId = "app-terminal-then-lost";

    metaSystem.handleAppHeartbeat(
        appId,
        100,
        10,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        System.currentTimeMillis(),
        new HashMap<>(),
        Collections.singletonMap("counter-a", 3L),
        labels,
        UUID.randomUUID().toString() + "#1");
    metaSystem.handleTerminalAppHeartbeat(
        appId,
        0,
        0,
        0,
        0,
        new HashMap<>(),
        new HashMap<>(),
        System.currentTimeMillis(),
        new HashMap<>(),
        counters,
        labels,
        UUID.randomUUID().toString() + "#2");

    Assert.assertTrue(metaSystem.appHeartbeatTime.containsKey(appId));
    Assert.assertEquals(100, metaSystem.partitionTotalWritten.sum());
    InOrder inOrder = Mockito.inOrder(metricsSource);
    inOrder
        .verify(metricsSource)
        .updateApplicationMetrics(
            Mockito.eq(appId),
            Mockito.eq(labels),
            Mockito.anyMap(),
            Mockito.eq(Collections.singletonMap("counter-a", 3L)));
    inOrder
        .verify(metricsSource)
        .updateApplicationMetrics(
            Mockito.eq(appId), Mockito.eq(labels), Mockito.anyMap(), Mockito.eq(counters));

    metaSystem.handleAppLost(appId, UUID.randomUUID().toString() + "#3");
    Assert.assertFalse(metaSystem.appHeartbeatTime.containsKey(appId));
    inOrder.verify(metricsSource).removeApplicationMetrics(appId);
  }

  @Test
  public void testAppLostFlushesPendingAppHeartbeatFirst() throws Exception {
    // A buffered app heartbeat accepted before AppLost must be applied before the AppLost,
    // so the app is not resurrected by a heartbeat flushed afterwards.
    long time1 = System.currentTimeMillis();
    metaSystem.handleAppHeartbeat(
        "app-lost",
        100,
        10,
        1,
        1,
        new HashMap<>(),
        new HashMap<>(),
        time1,
        new HashMap<>(),
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#1");
    metaSystem.handleAppLost("app-lost", UUID.randomUUID().toString() + "#2");

    Thread.sleep(2000);

    Assert.assertFalse(metaSystem.appHeartbeatTime.containsKey("app-lost"));
    // The pending heartbeat is flushed before AppLost, so its delta counters are not lost.
    Assert.assertEquals(100, metaSystem.partitionTotalWritten.sum());
  }

  @Test
  public void testWorkerLostAndRegisterWorkerFlushPendingWorkerHeartbeatFirst() throws Exception {
    metaSystem.handleRegisterWorker(
        "host1",
        1,
        2,
        3,
        4,
        5,
        "networkLocation1",
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#1");
    Thread.sleep(2000);
    Assert.assertEquals(1, metaSystem.workersMap.size());

    // A stale buffered heartbeat followed by WorkerLost and RegisterWorker for the same
    // worker: the heartbeat must be applied before the lifecycle requests, so it cannot
    // overwrite the freshly registered worker state.
    long staleTime = 1000L;
    metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        staleTime,
        false,
        WorkerStatus.normalWorkerStatus(),
        UUID.randomUUID().toString() + "#2");
    metaSystem.handleWorkerLost("host1", 1, 2, 3, 4, UUID.randomUUID().toString() + "#3");
    metaSystem.handleRegisterWorker(
        "host1",
        1,
        2,
        3,
        4,
        5,
        "networkLocation1",
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#4");

    Thread.sleep(2000);

    Assert.assertEquals(1, metaSystem.workersMap.size());
    WorkerInfo workerInfo = metaSystem.workersMap.values().iterator().next();
    Assert.assertTrue(
        "Stale heartbeat should not overwrite the registered worker state",
        workerInfo.lastHeartbeat() > staleTime);
  }

  // SteNicholas's case: the worker gets DecommissionThenIdle in the response to a Normal heartbeat
  // that is still buffered, and its report is applied before that heartbeat.
  @Test
  public void testBufferedNormalHeartbeatAppliedAfterReportKeepsWorker() throws Exception {
    restartWithManualFlush();
    WorkerInfo worker = registerWorker();
    long t = System.currentTimeMillis();

    workerEvent(worker, WorkerEventType.DecommissionThenIdle);
    sendHeartbeat(PbWorkerStatus.State.Normal, t, newRequestId());
    metaSystem.handleReportWorkerDecommission(Collections.singletonList(worker), newRequestId());
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));

    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));
    sendHeartbeat(PbWorkerStatus.State.InDecommissionThenIdle, t + 1_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));
  }

  // zaynt4606's case: a Normal heartbeat RPC times out and is retried with the same request id.
  // The retry is answered with DecommissionThenIdle, the worker reports and drains, and only then
  // does the original RPC reach the aggregator.
  @Test
  public void testLateOriginalNormalHeartbeatKeepsDecommissionWorker() throws Exception {
    restartWithManualFlush();
    WorkerInfo worker = registerWorker();
    long normalStart = System.currentTimeMillis() - 10_000;
    long drainStart = normalStart + 5_000;
    String normalHeartbeatRequestId = newRequestId();

    workerEvent(worker, WorkerEventType.DecommissionThenIdle);
    sendHeartbeat(PbWorkerStatus.State.Normal, normalStart, normalHeartbeatRequestId);
    metaSystem.handleReportWorkerDecommission(Collections.singletonList(worker), newRequestId());
    sendHeartbeat(PbWorkerStatus.State.InDecommissionThenIdle, drainStart, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));

    sendHeartbeat(PbWorkerStatus.State.Normal, normalStart, normalHeartbeatRequestId);
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));
    sendHeartbeat(PbWorkerStatus.State.InDecommissionThenIdle, drainStart, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));

    workerEvent(worker, WorkerEventType.Recommission);
    sendHeartbeat(PbWorkerStatus.State.InDecommissionThenIdle, drainStart, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    sendHeartbeat(PbWorkerStatus.State.Normal, drainStart + 5_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertFalse(metaSystem.decommissionWorkers.contains(worker));
  }

  // A heartbeat queued before Recommission is applied after it, but its reply did not carry the
  // event, so a late pre-drain Normal must not complete the Recommission.
  @Test
  public void testBatchedHeartbeatQueuedBeforeRecommissionDoesNotMarkDelivery() throws Exception {
    restartWithManualFlush();
    WorkerInfo worker = registerWorker();
    long t = System.currentTimeMillis();
    drainWorker(worker, t);

    sendHeartbeat(PbWorkerStatus.State.Idle, t + 2_000, newRequestId());
    workerEvent(worker, WorkerEventType.Recommission);
    metaSystem.getHeartbeatAggregator().flush();
    sendHeartbeat(PbWorkerStatus.State.Normal, t - 10_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();

    Assert.assertEquals(
        WorkerEventType.Recommission, metaSystem.workerEventInfos.get(worker).getEventType());
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));
    Assert.assertFalse(metaSystem.availableWorkers.contains(worker));
  }

  // The heartbeat is queued stamped with the event its reply carries. If the admin cancels and
  // re-issues that event before the flush, the stamp names the old one and does not deliver the
  // new one.
  @Test
  public void testStampForReplacedEventIsNotDelivery() throws Exception {
    restartWithManualFlush();
    WorkerInfo worker = registerWorker();
    long t = System.currentTimeMillis();
    drainWorker(worker, t);
    submitWorkerEvent(worker, ResourceProtos.WorkerEventType.Recommission, t - 60_000);

    WorkerEventInfo carried = sendHeartbeat(PbWorkerStatus.State.Idle, t + 2_000, newRequestId());
    Assert.assertEquals(t - 60_000, carried.getEventStartTime());
    submitWorkerEvent(worker, ResourceProtos.WorkerEventType.None, t - 55_000);
    submitWorkerEvent(worker, ResourceProtos.WorkerEventType.Recommission, t - 50_000);
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertFalse(metaSystem.workerEventInfos.get(worker).isDelivered());

    // This reply carries the new event, so only a later Normal heartbeat confirms it.
    sendHeartbeat(PbWorkerStatus.State.Normal, t + 3_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertNotNull(metaSystem.workerEventInfos.get(worker));
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));
    sendHeartbeat(PbWorkerStatus.State.Normal, t + 3_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertNull(metaSystem.workerEventInfos.get(worker));
    Assert.assertFalse(metaSystem.decommissionWorkers.contains(worker));
  }

  // A flush right after call 10 is queued, before its reply is sent, must still apply call 10 as
  // the heartbeat whose reply carried Recommission.
  @Test
  public void testFlushBeforeReplyKeepsDeliveryStamp() throws Exception {
    restartWithManualFlush();
    WorkerInfo worker = registerWorker();
    long t = System.currentTimeMillis();
    drainWorker(worker, t);
    workerEvent(worker, WorkerEventType.Recommission);
    long base = CALL_ID.addAndGet(100);

    WorkerEventInfo carried =
        sendHeartbeat(PbWorkerStatus.State.Idle, t + 2_000, requestIdAt(base + 10));
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertEquals(WorkerEventType.Recommission, carried.getEventType());
    WorkerEventInfo pending = metaSystem.workerEventInfos.get(worker);
    Assert.assertTrue(pending.isDelivered());
    Assert.assertEquals(Long.valueOf(base + 10), pending.getDeliveryCallId());

    sendHeartbeat(PbWorkerStatus.State.Normal, t + 3_000, requestIdAt(base + 11));
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertNull(metaSystem.workerEventInfos.get(worker));
    Assert.assertFalse(metaSystem.decommissionWorkers.contains(worker));
  }

  // Call 12 replaces call 11 in the batch. The delivery stays with call 11, so call 12 being
  // Normal confirms it. Had the stamp moved to call 12, it would not.
  @Test
  public void testCoalescedHeartbeatKeepsEarlierCallDelivery() throws Exception {
    restartWithManualFlush();
    WorkerInfo worker = registerWorker();
    long t = System.currentTimeMillis();
    drainWorker(worker, t);
    workerEvent(worker, WorkerEventType.Recommission);
    long base = CALL_ID.addAndGet(100);

    sendHeartbeat(PbWorkerStatus.State.Idle, t + 2_000, requestIdAt(base + 11));
    sendHeartbeat(PbWorkerStatus.State.Normal, t + 3_000, requestIdAt(base + 12));
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertNull(metaSystem.workerEventInfos.get(worker));
    Assert.assertFalse(metaSystem.decommissionWorkers.contains(worker));
  }

  @Test
  public void testMergeWorkerHeartbeatKeepsDeliveryEvidence() {
    ResourceProtos.WorkerHeartbeatRequest unstamped11 = heartbeatRequest(11).build();
    ResourceProtos.WorkerHeartbeatRequest stamped11 = stamp(heartbeatRequest(11), 100L, 11).build();
    ResourceProtos.WorkerHeartbeatRequest unstamped12 = heartbeatRequest(12).build();
    ResourceProtos.WorkerHeartbeatRequest stamped12 = stamp(heartbeatRequest(12), 100L, 12).build();
    ResourceProtos.WorkerHeartbeatRequest otherEvent12 =
        stamp(heartbeatRequest(12), 200L, 12).build();

    ResourceProtos.WorkerHeartbeatRequest merged =
        HeartbeatAggregator.mergeWorkerHeartbeat(stamped11, stamped12);
    Assert.assertEquals(12, merged.getCallId());
    Assert.assertEquals(11, merged.getDeliveredCallId());
    Assert.assertEquals(100L, merged.getDeliveredEventStartTime());

    merged = HeartbeatAggregator.mergeWorkerHeartbeat(stamped11, unstamped12);
    Assert.assertEquals(12, merged.getCallId());
    Assert.assertEquals(11, merged.getDeliveredCallId());

    Assert.assertEquals(
        stamped12, HeartbeatAggregator.mergeWorkerHeartbeat(unstamped11, stamped12));
    Assert.assertEquals(
        otherEvent12, HeartbeatAggregator.mergeWorkerHeartbeat(stamped11, otherEvent12));
  }

  private static ResourceProtos.WorkerHeartbeatRequest.Builder heartbeatRequest(long callId) {
    return ResourceProtos.WorkerHeartbeatRequest.newBuilder()
        .setHost("host1")
        .setRpcPort(1)
        .setPushPort(2)
        .setFetchPort(3)
        .setReplicatePort(4)
        .setTime(callId)
        .setCallId(callId);
  }

  private static ResourceProtos.WorkerHeartbeatRequest.Builder stamp(
      ResourceProtos.WorkerHeartbeatRequest.Builder heartbeat, long eventStartTime, long callId) {
    return heartbeat
        .setDeliveredEventStartTime(eventStartTime)
        .setDeliveredEventType(ResourceProtos.WorkerEventType.Recommission.getNumber())
        .setDeliveredCallId(callId);
  }

  private void submitWorkerEvent(
      WorkerInfo worker, ResourceProtos.WorkerEventType eventType, long eventStartTime)
      throws Exception {
    ratisServer.submitRequest(
        ResourceProtos.ResourceRequest.newBuilder()
            .setCmdType(ResourceProtos.Type.WorkerEvent)
            .setRequestId(newRequestId())
            .setWorkerEventRequest(
                ResourceProtos.WorkerEventRequest.newBuilder()
                    .setWorkerEventType(eventType)
                    .addWorkerAddress(MetaUtil.infoToAddr(worker))
                    .setEventStartTime(eventStartTime)
                    .build())
            .build());
  }

  // The leader stamps replies with the event start time from its own clock. A replica applying the
  // replicated WorkerEvent must store that time, not its own, or the stamp never matches.
  @Test
  public void testReplicatedEventStartTimeMatchesLeaderStamp() throws Exception {
    restartWithManualFlush();
    WorkerInfo worker = registerWorker();
    long t = System.currentTimeMillis();
    drainWorker(worker, t);
    long leaderEventStartTime = t - 60_000;

    ratisServer.submitRequest(
        ResourceProtos.ResourceRequest.newBuilder()
            .setCmdType(ResourceProtos.Type.WorkerEvent)
            .setRequestId(newRequestId())
            .setWorkerEventRequest(
                ResourceProtos.WorkerEventRequest.newBuilder()
                    .setWorkerEventType(ResourceProtos.WorkerEventType.Recommission)
                    .addWorkerAddress(MetaUtil.infoToAddr(worker))
                    .setEventStartTime(leaderEventStartTime)
                    .build())
            .build());
    Assert.assertEquals(
        leaderEventStartTime, metaSystem.workerEventInfos.get(worker).getEventStartTime());

    sendHeartbeat(PbWorkerStatus.State.Idle, t + 2_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    sendHeartbeat(PbWorkerStatus.State.Normal, t + 3_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertNull(metaSystem.workerEventInfos.get(worker));
    Assert.assertFalse(metaSystem.decommissionWorkers.contains(worker));
  }

  private void drainWorker(WorkerInfo worker, long t) {
    workerEvent(worker, WorkerEventType.DecommissionThenIdle);
    metaSystem.handleReportWorkerDecommission(Collections.singletonList(worker), newRequestId());
    sendHeartbeat(PbWorkerStatus.State.InDecommissionThenIdle, t + 1_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    sendHeartbeat(PbWorkerStatus.State.Idle, t + 2_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));
    Assert.assertNull(metaSystem.workerEventInfos.get(worker));
  }

  // Second decommission cycle: the recommission Normal heartbeat is still buffered when the admin
  // decommissions the worker again and the worker reports. The buffered Normal is applied after the
  // report, but the Recommission event it would confirm is already replaced.
  @Test
  public void testSecondCycleReportAfterBufferedRecommissionKeepsWorker() throws Exception {
    restartWithManualFlush();
    WorkerInfo worker = registerWorker();
    long t = System.currentTimeMillis();

    workerEvent(worker, WorkerEventType.DecommissionThenIdle);
    metaSystem.handleReportWorkerDecommission(Collections.singletonList(worker), newRequestId());
    sendHeartbeat(PbWorkerStatus.State.InDecommissionThenIdle, t + 1_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    sendHeartbeat(PbWorkerStatus.State.Idle, t + 2_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));
    Assert.assertNull(metaSystem.workerEventInfos.get(worker));

    workerEvent(worker, WorkerEventType.Recommission);
    sendHeartbeat(PbWorkerStatus.State.Normal, t + 3_000, newRequestId());
    workerEvent(worker, WorkerEventType.DecommissionThenIdle);
    metaSystem.handleReportWorkerDecommission(Collections.singletonList(worker), newRequestId());
    metaSystem.getHeartbeatAggregator().flush();
    sendHeartbeat(PbWorkerStatus.State.InDecommissionThenIdle, t + 4_000, newRequestId());
    metaSystem.getHeartbeatAggregator().flush();

    Assert.assertEquals(PbWorkerStatus.State.InDecommissionThenIdle, workerState(worker));
    Assert.assertTrue(metaSystem.decommissionWorkers.contains(worker));
  }

  private void workerEvent(WorkerInfo worker, WorkerEventType eventType) {
    metaSystem.handleWorkerEvent(
        eventType.getNumber(), Collections.singletonList(worker), newRequestId());
  }

  // Worker call ids only grow, and heartbeats are ordered against each other by them.
  private static String newRequestId() {
    return requestIdAt(CALL_ID.incrementAndGet());
  }

  private static String requestIdAt(long callId) {
    return MasterClient.encodeRequestId(UUID.randomUUID().toString(), callId);
  }

  private WorkerInfo registerWorker() {
    metaSystem.handleRegisterWorker(
        "host1",
        1,
        2,
        3,
        4,
        5,
        "networkLocation1",
        new HashMap<>(),
        new HashMap<>(),
        UUID.randomUUID().toString() + "#1");
    Assert.assertEquals(1, metaSystem.workersMap.size());
    return new WorkerInfo("host1", 1, 2, 3, 4);
  }

  private PbWorkerStatus.State workerState(WorkerInfo worker) {
    return metaSystem.workersMap.get(worker.toUniqueId()).getWorkerStatus().getState();
  }

  private WorkerEventInfo sendHeartbeat(
      PbWorkerStatus.State state, long stateStartTime, String requestId) {
    return metaSystem.handleWorkerHeartbeat(
        "host1",
        1,
        2,
        3,
        4,
        new HashMap<>(),
        new HashMap<>(),
        System.currentTimeMillis(),
        false,
        new WorkerStatus(state.getNumber(), stateStartTime),
        requestId);
  }

  private long lastAppliedIndex() {
    return ratisServer.getMasterStateMachine().getLastAppliedTermIndex().getIndex();
  }
}
