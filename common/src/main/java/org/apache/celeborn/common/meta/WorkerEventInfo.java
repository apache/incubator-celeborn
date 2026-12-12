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

package org.apache.celeborn.common.meta;

import java.io.Serializable;
import java.util.Objects;

import org.apache.celeborn.common.protocol.WorkerEventType;

public class WorkerEventInfo implements Serializable {
  private static final long serialVersionUID = 5681914909039445235L;
  private int eventTypeValue;
  private long eventStartTime;
  // Whether every replica stores the same start time (taken from the replicated request). A
  // legacy HA entry carries none, so each replica used its own clock.
  private final boolean sharedStartTime;
  // Delivery state is not part of equality.
  // Whether a heartbeat reply has carried this event to the worker.
  private boolean delivered;
  // Highest worker call id whose reply carried this event, or null if none was known.
  private Long deliveryCallId;

  public WorkerEventInfo(int eventTypeValue, long eventStartTime) {
    this(eventTypeValue, eventStartTime, true, false, null);
  }

  public WorkerEventInfo(int eventTypeValue, long eventStartTime, boolean delivered) {
    this(eventTypeValue, eventStartTime, true, delivered, null);
  }

  public WorkerEventInfo(
      int eventTypeValue,
      long eventStartTime,
      boolean sharedStartTime,
      boolean delivered,
      Long deliveryCallId) {
    this.eventTypeValue = eventTypeValue;
    this.eventStartTime = eventStartTime;
    this.sharedStartTime = sharedStartTime;
    this.delivered = delivered;
    this.deliveryCallId = deliveryCallId;
  }

  public boolean hasSharedStartTime() {
    return sharedStartTime;
  }

  public synchronized boolean isDelivered() {
    return delivered;
  }

  public synchronized Long getDeliveryCallId() {
    return deliveryCallId;
  }

  /**
   * Whether a heartbeat with this worker call id was sent after a reply carried the event, as far
   * as call ids tell. A heartbeat with an id at or below a delivering call may predate delivery.
   */
  public synchronized boolean deliveredBefore(Long callId) {
    return delivered && (callId == null || deliveryCallId == null || callId > deliveryCallId);
  }

  /** Records that the reply to the worker call (null if unknown) carried this event. */
  public synchronized void markDelivered(Long callId) {
    delivered = true;
    if (callId != null && (deliveryCallId == null || callId > deliveryCallId)) {
      deliveryCallId = callId;
    }
  }

  /**
   * Whether a heartbeat stamp names this event. Without a shared start time the replicas cannot
   * agree on one, so the type alone is compared, which every replica sees the same.
   */
  public boolean matchesStamp(int stampEventTypeValue, long stampEventStartTime) {
    return eventTypeValue == stampEventTypeValue
        && (!sharedStartTime || eventStartTime == stampEventStartTime);
  }

  public boolean isSameEvent(int eventTypeValue) {
    return this.eventTypeValue == eventTypeValue;
  }

  public WorkerEventType getEventType() {
    return WorkerEventType.forNumber(eventTypeValue);
  }

  public long getEventStartTime() {
    return eventStartTime;
  }

  public void setEventStartTime(long eventStartTime) {
    this.eventStartTime = eventStartTime;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof WorkerEventInfo)) {
      return false;
    }
    WorkerEventInfo that = (WorkerEventInfo) o;
    return eventTypeValue == that.eventTypeValue && getEventStartTime() == that.getEventStartTime();
  }

  @Override
  public int hashCode() {
    return Objects.hash(eventTypeValue, getEventStartTime());
  }

  @Override
  public synchronized String toString() {
    final StringBuilder sb = new StringBuilder("WorkerEventInfo{");
    sb.append("eventType=").append(getEventType());
    sb.append(", eventStartTime=").append(eventStartTime);
    sb.append(", sharedStartTime=").append(sharedStartTime);
    sb.append(", delivered=").append(delivered);
    sb.append(", deliveryCallId=").append(deliveryCallId);
    sb.append('}');
    return sb.toString();
  }
}
