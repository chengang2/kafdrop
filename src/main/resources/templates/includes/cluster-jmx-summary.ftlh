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
    <tr>
        <td><i class="fa fa-tachometer"></i>&nbsp;&nbsp;JMX metrics</td>
        <#if !jmxMetricsSnapshot.lastUpdated??>
            <td class="text-muted">Collecting initial JMX snapshot...</td>
        <#elseif jmxMetricsSnapshot.globalError??>
            <td class="warning">
                <i class="fa fa-warning"></i> ${jmxMetricsSnapshot.globalError}
                <span class="text-muted ml-2">(updated ${jmxMetricsSnapshot.formattedLastUpdated})</span>
            </td>
        <#elseif !jmxMetricsSnapshot.anyBrokerReachable>
            <td class="warning">
                <i class="fa fa-warning"></i> 0/${jmxMetricsSnapshot.totalBrokerCount} brokers reachable
                <#if jmxMetricsSnapshot.unreachableBrokers?size gt 0>
                    (<#list jmxMetricsSnapshot.unreachableBrokers as ub>broker ${ub.brokerId} ${ub.endpoint}<#if ub_has_next>, </#if></#list>)
                </#if>
                <span class="text-muted ml-2">(updated ${jmxMetricsSnapshot.formattedLastUpdated})</span>
            </td>
        <#else>
            <td <#if !jmxMetricsSnapshot.allBrokersReachable>class="warning"</#if>>
                ${jmxMetricsSnapshot.reachableBrokerCount}/${jmxMetricsSnapshot.totalBrokerCount} brokers reachable
                <#if !jmxMetricsSnapshot.allBrokersReachable>
                    (unreachable: <#list jmxMetricsSnapshot.unreachableBrokers as ub>broker ${ub.brokerId} ${ub.endpoint}<#if ub_has_next>, </#if></#list>)
                </#if>
                &nbsp;|&nbsp;
                <span title="${jmxMetricsSnapshot.clusterMetrics.messagesInPerSec.tooltip}">
                    Msg in: <strong>${jmxMetricsSnapshot.clusterMetrics.messagesInPerSec.formattedOneMinuteDecimal}/s</strong>
                </span>
                &nbsp;|&nbsp;
                <span title="${jmxMetricsSnapshot.clusterMetrics.bytesInPerSec.tooltip}">
                    Bytes in: <strong>${jmxMetricsSnapshot.clusterMetrics.bytesInPerSec.formattedOneMinuteRate}/s</strong>
                </span>
                &nbsp;|&nbsp;
                <span title="${jmxMetricsSnapshot.clusterMetrics.bytesOutPerSec.tooltip}">
                    Bytes out: <strong>${jmxMetricsSnapshot.clusterMetrics.bytesOutPerSec.formattedOneMinuteRate}/s</strong>
                </span>
                <span class="text-muted ml-2">(1 min | updated ${jmxMetricsSnapshot.formattedLastUpdated})</span>
            </td>
        </#if>
    </tr>
</#if>
