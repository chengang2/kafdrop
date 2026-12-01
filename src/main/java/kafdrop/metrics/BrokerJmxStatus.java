/*
 * Copyright 2026 Kafdrop contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafdrop.metrics;

/**
 * Health and endpoint status for a single Kafka broker JMX scrape attempt.
 */
public final class BrokerJmxStatus {
  private final int brokerId;
  private final String host;
  private final Integer jmxPort;
  private final boolean reachable;
  private final String errorMessage;

  public BrokerJmxStatus(int brokerId, String host, Integer jmxPort, boolean reachable, String errorMessage) {
    this.brokerId = brokerId;
    this.host = host;
    this.jmxPort = jmxPort;
    this.reachable = reachable;
    this.errorMessage = errorMessage;
  }

  public static BrokerJmxStatus reachable(int brokerId, String host, int jmxPort) {
    return new BrokerJmxStatus(brokerId, host, jmxPort, true, null);
  }

  public static BrokerJmxStatus unreachable(int brokerId, String host, Integer jmxPort, String errorMessage) {
    return new BrokerJmxStatus(brokerId, host, jmxPort, false, errorMessage);
  }

  public int getBrokerId() {
    return brokerId;
  }

  public String getHost() {
    return host;
  }

  public Integer getJmxPort() {
    return jmxPort;
  }

  public boolean isReachable() {
    return reachable;
  }

  public String getErrorMessage() {
    return errorMessage;
  }

  public String getEndpoint() {
    return (host != null ? host : "unknown") + ":" + (jmxPort != null ? jmxPort : "-");
  }
}
