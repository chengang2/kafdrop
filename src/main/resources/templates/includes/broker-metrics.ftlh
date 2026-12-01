<#--
 Copyright 2026 Kafdrop contributors.

 Licensed under the Apache License, Version 2.0 (the "License");
 you may not use this file except in compliance with the License.
 You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
-->
<#if (jmxMetricsEnabled!false) && jmxMetricsSnapshot??>
    <div id="broker-metrics" class="mb-4">
        <h3>
            Metrics
            <small class="text-muted" style="font-size: 0.55em; font-weight: normal;">
                <#if !jmxMetricsSnapshot.lastUpdated??>
                    (collecting initial JMX snapshot...)
                <#elseif brokerJmxStatus??>
                    (JMX ${brokerJmxStatus.endpoint} | updated ${jmxMetricsSnapshot.formattedLastUpdated})
                <#else>
                    (updated ${jmxMetricsSnapshot.formattedLastUpdated})
                </#if>
            </small>
        </h3>

        <#if !jmxMetricsSnapshot.lastUpdated??>
            <div class="alert alert-secondary py-2">
                Collecting initial JMX metrics from broker ${broker.id}. Refresh shortly.
            </div>
        <#elseif jmxMetricsSnapshot.globalError??>
            <div class="alert alert-warning py-2">
                <i class="fa fa-warning"></i> ${jmxMetricsSnapshot.globalError}
            </div>
        <#elseif !brokerMetrics??>
            <div class="alert alert-warning py-2">
                <i class="fa fa-warning"></i> Unable to collect JMX metrics from broker ${broker.id}<#if brokerJmxStatus??>: ${brokerJmxStatus.endpoint} (${brokerJmxStatus.errorMessage!"unreachable"})</#if>
            </div>
        <#else>
            <table id="broker-metrics-table" class="table table-bordered" style="max-width: 780px;">
                <thead>
                <tr>
                    <th>Rate</th>
                    <th class="text-right">Mean</th>
                    <th class="text-right">1 min</th>
                    <th class="text-right">5 min</th>
                    <th class="text-right">15 min</th>
                </tr>
                </thead>
                <tbody>
                <tr>
                    <td>Messages in /sec</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.messagesInPerSec.exactMeanRate}/s">${brokerMetrics.messagesInPerSec.formattedMeanRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.messagesInPerSec.exactOneMinuteRate}/s">${brokerMetrics.messagesInPerSec.formattedOneMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.messagesInPerSec.exactFiveMinuteRate}/s">${brokerMetrics.messagesInPerSec.formattedFiveMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.messagesInPerSec.exactFifteenMinuteRate}/s">${brokerMetrics.messagesInPerSec.formattedFifteenMinuteRate}</td>
                </tr>
                <tr>
                    <td>Bytes in /sec</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesInPerSec.exactMeanRate} B/s">${brokerMetrics.bytesInPerSec.formattedMeanRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesInPerSec.exactOneMinuteRate} B/s">${brokerMetrics.bytesInPerSec.formattedOneMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesInPerSec.exactFiveMinuteRate} B/s">${brokerMetrics.bytesInPerSec.formattedFiveMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesInPerSec.exactFifteenMinuteRate} B/s">${brokerMetrics.bytesInPerSec.formattedFifteenMinuteRate}</td>
                </tr>
                <tr>
                    <td>Bytes out /sec</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesOutPerSec.exactMeanRate} B/s">${brokerMetrics.bytesOutPerSec.formattedMeanRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesOutPerSec.exactOneMinuteRate} B/s">${brokerMetrics.bytesOutPerSec.formattedOneMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesOutPerSec.exactFiveMinuteRate} B/s">${brokerMetrics.bytesOutPerSec.formattedFiveMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesOutPerSec.exactFifteenMinuteRate} B/s">${brokerMetrics.bytesOutPerSec.formattedFifteenMinuteRate}</td>
                </tr>
                <tr <#if brokerMetrics.bytesRejectedPerSec.oneMinuteRate gt 0>class="warning"</#if>>
                    <td>Bytes rejected /sec</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesRejectedPerSec.exactMeanRate} B/s">${brokerMetrics.bytesRejectedPerSec.formattedMeanRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesRejectedPerSec.exactOneMinuteRate} B/s">${brokerMetrics.bytesRejectedPerSec.formattedOneMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesRejectedPerSec.exactFiveMinuteRate} B/s">${brokerMetrics.bytesRejectedPerSec.formattedFiveMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.bytesRejectedPerSec.exactFifteenMinuteRate} B/s">${brokerMetrics.bytesRejectedPerSec.formattedFifteenMinuteRate}</td>
                </tr>
                <tr <#if brokerMetrics.failedFetchRequestsPerSec.oneMinuteRate gt 0>class="warning"</#if>>
                    <td>Failed fetch request /sec</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.failedFetchRequestsPerSec.exactMeanRate}/s">${brokerMetrics.failedFetchRequestsPerSec.formattedMeanRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.failedFetchRequestsPerSec.exactOneMinuteRate}/s">${brokerMetrics.failedFetchRequestsPerSec.formattedOneMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.failedFetchRequestsPerSec.exactFiveMinuteRate}/s">${brokerMetrics.failedFetchRequestsPerSec.formattedFiveMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.failedFetchRequestsPerSec.exactFifteenMinuteRate}/s">${brokerMetrics.failedFetchRequestsPerSec.formattedFifteenMinuteRate}</td>
                </tr>
                <tr <#if brokerMetrics.failedProduceRequestsPerSec.oneMinuteRate gt 0>class="warning"</#if>>
                    <td>Failed produce request /sec</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.failedProduceRequestsPerSec.exactMeanRate}/s">${brokerMetrics.failedProduceRequestsPerSec.formattedMeanRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.failedProduceRequestsPerSec.exactOneMinuteRate}/s">${brokerMetrics.failedProduceRequestsPerSec.formattedOneMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.failedProduceRequestsPerSec.exactFiveMinuteRate}/s">${brokerMetrics.failedProduceRequestsPerSec.formattedFiveMinuteRate}</td>
                    <td class="text-right font-weight-bold" title="${brokerMetrics.failedProduceRequestsPerSec.exactFifteenMinuteRate}/s">${brokerMetrics.failedProduceRequestsPerSec.formattedFifteenMinuteRate}</td>
                </tr>
                </tbody>
            </table>

            <#if brokerHealth?? && brokerHealth.isAvailable()>
                <h4 class="mt-4">Broker Health</h4>
                <table id="broker-health-table" class="table table-bordered table-sm" style="max-width: 780px;">
                    <thead>
                    <tr>
                        <th>Metric</th>
                        <th class="text-right">Value</th>
                        <th>Description</th>
                    </tr>
                    </thead>
                    <tbody>
                    <tr>
                        <td>Request handler idle (1 min)</td>
                        <td class="text-right font-weight-bold<#if brokerHealth.isRequestHandlerIdleLow()> text-warning</#if>">${brokerHealth.formattedRequestHandlerIdle}</td>
                        <td class="text-muted small">I/O request handler thread pool idle ratio (&lt; 30% indicates I/O or CPU pressure)</td>
                    </tr>
                    <tr>
                        <td>Network processor idle</td>
                        <td class="text-right font-weight-bold<#if brokerHealth.isNetworkProcessorIdleLow()> text-warning</#if>">${brokerHealth.formattedNetworkProcessorIdle}</td>
                        <td class="text-muted small">Socket network thread pool idle ratio (&lt; 30% indicates network saturation)</td>
                    </tr>
                    <tr>
                        <td>Under-replicated partitions</td>
                        <td class="text-right font-weight-bold<#if brokerHealth.hasUnderReplicatedPartitions()> text-warning</#if>">${brokerHealth.formattedUnderReplicatedPartitions}</td>
                        <td class="text-muted small">Partitions on this broker with ISR smaller than replica set</td>
                    </tr>
                    <tr>
                        <td>Under min-ISR partitions</td>
                        <td class="text-right font-weight-bold<#if brokerHealth.hasUnderMinIsrPartitions()> text-warning</#if>">${brokerHealth.formattedUnderMinIsrPartitions}</td>
                        <td class="text-muted small">Partitions below min.insync.replicas (acks=all writes will fail)</td>
                    </tr>
                    <#if brokerHealth.offlinePartitionsCount??>
                        <tr>
                            <td>Offline partitions</td>
                            <td class="text-right font-weight-bold<#if brokerHealth.hasOfflinePartitions()> text-warning</#if>">${brokerHealth.formattedOfflinePartitionsCount}</td>
                            <td class="text-muted small">Partitions without an active leader (reported by controller)</td>
                        </tr>
                    </#if>
                    </tbody>
                </table>
            </#if>
        </#if>
    </div>
</#if>
