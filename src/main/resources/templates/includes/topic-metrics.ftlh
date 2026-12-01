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
    <div class="row">
        <div id="topic-metrics" class="col-md-8">
            <h3>
                Metrics
                <small class="text-muted" style="font-size: 0.55em; font-weight: normal;">
                    <#if !jmxMetricsSnapshot.lastUpdated??>
                        (collecting initial JMX snapshot...)
                    <#else>
                        (${jmxMetricsSnapshot.reachableBrokerCount}/${jmxMetricsSnapshot.totalBrokerCount} brokers | updated ${jmxMetricsSnapshot.formattedLastUpdated})
                    </#if>
                </small>
            </h3>

            <#if !jmxMetricsSnapshot.lastUpdated??>
                <div class="alert alert-secondary py-2">
                    Collecting initial JMX metrics from Kafka brokers. Refresh shortly.
                </div>
            <#elseif jmxMetricsSnapshot.globalError??>
                <div class="alert alert-warning py-2">
                    <i class="fa fa-warning"></i> ${jmxMetricsSnapshot.globalError}
                </div>
            <#elseif !jmxMetricsSnapshot.anyBrokerReachable>
                <div class="alert alert-warning py-2">
                    <i class="fa fa-warning"></i> Unable to collect JMX metrics from any broker:
                    <#list jmxMetricsSnapshot.unreachableBrokers as ub>
                        broker ${ub.brokerId} (${ub.endpoint}: ${ub.errorMessage!"unreachable"})<#if ub_has_next>; </#if>
                    </#list>
                </div>
            <#else>
                <#if !jmxMetricsSnapshot.allBrokersReachable>
                    <div class="alert alert-warning py-1 mb-2 small">
                        <i class="fa fa-warning"></i> Partial metrics (${jmxMetricsSnapshot.reachableBrokerCount}/${jmxMetricsSnapshot.totalBrokerCount} brokers). Unreachable:
                        <#list jmxMetricsSnapshot.unreachableBrokers as ub>
                            broker ${ub.brokerId} (${ub.endpoint})<#if ub_has_next>, </#if>
                        </#list>
                    </div>
                </#if>

                <#assign m = topicMetrics!jmxMetricsSnapshot.getMetricsForTopic(topic.name)>
                <table id="topic-metrics-table" class="table table-bordered">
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
                        <td class="text-right font-weight-bold" title="${m.messagesInPerSec.exactMeanRate}/s">${m.messagesInPerSec.formattedMeanRate}</td>
                        <td class="text-right font-weight-bold" title="${m.messagesInPerSec.exactOneMinuteRate}/s">${m.messagesInPerSec.formattedOneMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.messagesInPerSec.exactFiveMinuteRate}/s">${m.messagesInPerSec.formattedFiveMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.messagesInPerSec.exactFifteenMinuteRate}/s">${m.messagesInPerSec.formattedFifteenMinuteRate}</td>
                    </tr>
                    <tr>
                        <td>Bytes in /sec</td>
                        <td class="text-right font-weight-bold" title="${m.bytesInPerSec.exactMeanRate} B/s">${m.bytesInPerSec.formattedMeanRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesInPerSec.exactOneMinuteRate} B/s">${m.bytesInPerSec.formattedOneMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesInPerSec.exactFiveMinuteRate} B/s">${m.bytesInPerSec.formattedFiveMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesInPerSec.exactFifteenMinuteRate} B/s">${m.bytesInPerSec.formattedFifteenMinuteRate}</td>
                    </tr>
                    <tr>
                        <td>Bytes out /sec</td>
                        <td class="text-right font-weight-bold" title="${m.bytesOutPerSec.exactMeanRate} B/s">${m.bytesOutPerSec.formattedMeanRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesOutPerSec.exactOneMinuteRate} B/s">${m.bytesOutPerSec.formattedOneMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesOutPerSec.exactFiveMinuteRate} B/s">${m.bytesOutPerSec.formattedFiveMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesOutPerSec.exactFifteenMinuteRate} B/s">${m.bytesOutPerSec.formattedFifteenMinuteRate}</td>
                    </tr>
                    <tr <#if m.bytesRejectedPerSec.oneMinuteRate gt 0>class="warning"</#if>>
                        <td>Bytes rejected /sec</td>
                        <td class="text-right font-weight-bold" title="${m.bytesRejectedPerSec.exactMeanRate} B/s">${m.bytesRejectedPerSec.formattedMeanRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesRejectedPerSec.exactOneMinuteRate} B/s">${m.bytesRejectedPerSec.formattedOneMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesRejectedPerSec.exactFiveMinuteRate} B/s">${m.bytesRejectedPerSec.formattedFiveMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.bytesRejectedPerSec.exactFifteenMinuteRate} B/s">${m.bytesRejectedPerSec.formattedFifteenMinuteRate}</td>
                    </tr>
                    <tr <#if m.failedFetchRequestsPerSec.oneMinuteRate gt 0>class="warning"</#if>>
                        <td>Failed fetch request /sec</td>
                        <td class="text-right font-weight-bold" title="${m.failedFetchRequestsPerSec.exactMeanRate}/s">${m.failedFetchRequestsPerSec.formattedMeanRate}</td>
                        <td class="text-right font-weight-bold" title="${m.failedFetchRequestsPerSec.exactOneMinuteRate}/s">${m.failedFetchRequestsPerSec.formattedOneMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.failedFetchRequestsPerSec.exactFiveMinuteRate}/s">${m.failedFetchRequestsPerSec.formattedFiveMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.failedFetchRequestsPerSec.exactFifteenMinuteRate}/s">${m.failedFetchRequestsPerSec.formattedFifteenMinuteRate}</td>
                    </tr>
                    <tr <#if m.failedProduceRequestsPerSec.oneMinuteRate gt 0>class="warning"</#if>>
                        <td>Failed produce request /sec</td>
                        <td class="text-right font-weight-bold" title="${m.failedProduceRequestsPerSec.exactMeanRate}/s">${m.failedProduceRequestsPerSec.formattedMeanRate}</td>
                        <td class="text-right font-weight-bold" title="${m.failedProduceRequestsPerSec.exactOneMinuteRate}/s">${m.failedProduceRequestsPerSec.formattedOneMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.failedProduceRequestsPerSec.exactFiveMinuteRate}/s">${m.failedProduceRequestsPerSec.formattedFiveMinuteRate}</td>
                        <td class="text-right font-weight-bold" title="${m.failedProduceRequestsPerSec.exactFifteenMinuteRate}/s">${m.failedProduceRequestsPerSec.formattedFifteenMinuteRate}</td>
                    </tr>
                    </tbody>
                </table>
            </#if>
        </div>
    </div>
</#if>
