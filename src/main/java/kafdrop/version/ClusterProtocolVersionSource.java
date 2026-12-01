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

package kafdrop.version;

/**
 * Source for probing Kafka cluster protocol version metadata via the Kafka AdminClient protocol
 * (no JMX required): {@code metadata.version} from {@code DescribeFeatures} on KRaft/3.x clusters,
 * and {@code inter.broker.protocol.version} fallback on legacy ZooKeeper clusters.
 */
public interface ClusterProtocolVersionSource {
  ProtocolVersionInfo probe();

  record ProtocolVersionInfo(Short metadataVersionLevel,
                             String metadataVersion,
                             String interBrokerProtocolVersion) {
    public static final ProtocolVersionInfo EMPTY = new ProtocolVersionInfo(null, null, null);

    public boolean hasAnyVersion() {
      return metadataVersion != null || interBrokerProtocolVersion != null;
    }
  }
}
