<#--
 Copyright 2021 Kafdrop contributors.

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
<#import "/spring.ftl" as spring />
<#import "lib/template.ftlh" as template>
<@template.header "Broker List">
    <link type="text/css" rel="stylesheet" href="<@spring.url '/css/cluster-overview.css'/>"/>
</@template.header>

<script src="<@spring.url '/js/powerFilter.js'/>"></script>
<script src="<@spring.url '/js/topic-table-sort.js'/>"></script>


<#setting number_format="0">
<div>
    <div id="kafdropVersion">${buildProperties.getVersion()} [${buildProperties.getTime()}]</div>

    <h2>Kafka Cluster Overview</h2>
    <div id="cluster-overview">
        <table class="table table-bordered">
            <tbody>
            <tr>
                <td><i class="fa fa-server"></i>&nbsp;&nbsp;Bootstrap servers</td>
                <td>${bootstrapServers}</td>
            </tr>
            <#include "includes/cluster-kafka-version.ftlh">
            <tr>
                <td><i class="fa fa-database"></i>&nbsp;&nbsp;Total topics</td>
                <td>${clusterSummary.topicCount}</td>
            </tr>
            <tr>
                <td><i class="fa fa-pie-chart"></i>&nbsp;&nbsp;Total partitions</td>
                <td>${clusterSummary.partitionCount}</td>
            </tr>
            <tr>
                <td><i class="fa fa-trophy"></i>&nbsp;&nbsp;Total preferred partition leader</td>
                <td <#if clusterSummary.preferredReplicaPercent lt 1.0>class="warning"</#if>>${clusterSummary.preferredReplicaPercent?string.percent}</td>
            </tr>
            <tr>
                <td><i class="fa fa-heartbeat"></i>&nbsp;&nbsp;Total under-replicated partitions</td>
                <td <#if clusterSummary.underReplicatedCount gt 0>class="warning"</#if>>${clusterSummary.underReplicatedCount}</td>
            </tr>
            <#include "includes/cluster-jmx-summary.ftlh">
            <#include "includes/cluster-kraft-quorum.ftlh">
            </tbody>
        </table>
    </div>

    <div id="brokers">
        <h3><i class="fa fa-server"></i> Brokers</h3>
        <div class="table-responsive brokers-table-wrap">
            <table id="brokers-table" class="table table-bordered table-hover">
                <thead>
                <tr>
                    <th><i class="fa fa-tag"></i>ID</th>
                    <th><i class="fa fa-laptop"></i>Host</th>
                    <th class="text-center"><i class="fa fa-plug"></i>Port</th>
                    <th class="text-center"><i class="fa fa-server"></i>Rack</th>
                    <th class="text-center"><i class="fa fa-trophy"></i>Controller</th>
                    <th class="text-right">
                        <i class="fa fa-pie-chart"></i>Partitions (%)
                        <a title="Number of partitions this broker is the leader for (% of total)"
                           data-toggle="tooltip" data-placement="top" href="#">
                            <i class="fa fa-question-circle"></i>
                        </a>
                    </th>
                    <#if (jmxMetricsEnabled!false)>
                        <th class="text-center"><i class="fa fa-plug"></i>JMX Port</th>
                        <th class="text-right">
                            Messages In/Sec
                            <a title="1-minute incoming message rate on this broker (JMX MessagesInPerSec)"
                               data-toggle="tooltip" data-placement="top" href="#">
                                <i class="fa fa-question-circle"></i>
                            </a>
                        </th>
                        <th class="text-right">
                            Bytes In/Sec
                            <a title="1-minute incoming byte rate on this broker (JMX BytesInPerSec)"
                               data-toggle="tooltip" data-placement="top" href="#">
                                <i class="fa fa-question-circle"></i>
                            </a>
                        </th>
                        <th class="text-right">
                            Bytes Out/Sec
                            <a title="1-minute outgoing byte rate on this broker (JMX BytesOutPerSec)"
                               data-toggle="tooltip" data-placement="top" href="#">
                                <i class="fa fa-question-circle"></i>
                            </a>
                        </th>
                        <th class="text-right">
                            Size
                            <a title="Total log disk size across all replicas on this broker (DescribeLogDirs)"
                               data-toggle="tooltip" data-placement="top" href="#">
                                <i class="fa fa-question-circle"></i>
                            </a>
                        </th>
                    </#if>
                </tr>
                </thead>
                <tbody>
                <#if brokers?size == 0>
                    <tr>
                        <td class="danger text-danger" colspan="${(jmxMetricsEnabled!false)?then(11, 6)}"><i class="fa fa-warning"></i> No brokers available</td>
                    </tr>
                <#elseif missingBrokerIds?size gt 0>
                    <tr>
                        <td class="danger text-danger" colspan="${(jmxMetricsEnabled!false)?then(11, 6)}"><i class="fa fa-warning"></i> Missing
                            brokers: <#list missingBrokerIds as b>${b}<#if b_has_next>, </#if></#list></td>
                    </tr>
                </#if>
                <#list brokers as b>
                    <#assign isController = (kraftQuorum??)?then(kraftQuorum.isBrokerController(b.id, b.controller), b.controller)>
                    <tr>
                        <td><a class="broker-id-link" href="<@spring.url '/broker/${b.id}'/>"><i class="fa fa-info-circle fa-lg"></i><span>${b.id}</span></a></td>
                        <td class="broker-numeric">${b.host?if_exists}</td>
                        <td class="text-center broker-numeric">${b.port?string}</td>
                        <td class="text-center"><#if b.rack??>${b.rack}<#else><span class="text-muted">-</span></#if></td>
                        <td class="text-center"><#if isController><span class="badge badge-success broker-controller-badge">Yes</span><#else><span class="text-muted">No</span></#if></td>
                        <td class="text-right broker-numeric">${(clusterSummary.getBrokerLeaderPartitionCount(b.id))!0}<span class="broker-ratio">(${(clusterSummary.getBrokerLeaderPartitionRatio(b.id))?string.percent})</span></td>
                        <#if (jmxMetricsEnabled!false)>
                            <#if jmxMetricsSnapshot?? && (jmxMetricsSnapshot.getStatusForBroker(b.id))??>
                                <#assign bStatus = jmxMetricsSnapshot.getStatusForBroker(b.id)>
                                <td class="text-center broker-numeric<#if !bStatus.isReachable()> warning</#if>" <#if !bStatus.isReachable()>title="${bStatus.errorMessage!'unreachable'}"</#if>>
                                    <#if bStatus.jmxPort??>${bStatus.jmxPort?string}<#else><span class="text-muted">-</span></#if>
                                </td>
                            <#else>
                                <td class="text-center text-muted">-</td>
                            </#if>
                            <#if jmxMetricsSnapshot?? && (jmxMetricsSnapshot.getMetricsForBroker(b.id))??>
                                <#assign bm = jmxMetricsSnapshot.getMetricsForBroker(b.id)>
                                <td class="text-right broker-numeric" title="${bm.messagesInPerSec.tooltip}">${bm.messagesInPerSec.formattedOneMinuteDecimal}</td>
                                <td class="text-right broker-numeric" title="${bm.bytesInPerSec.tooltip}">${bm.bytesInPerSec.formattedOneMinuteRate}</td>
                                <td class="text-right broker-numeric" title="${bm.bytesOutPerSec.tooltip}">${bm.bytesOutPerSec.formattedOneMinuteRate}</td>
                            <#else>
                                <td class="text-right text-muted">-</td>
                                <td class="text-right text-muted">-</td>
                                <td class="text-right text-muted">-</td>
                            </#if>
                            <#if jmxMetricsSnapshot??>
                                <td class="text-right broker-numeric broker-size-cell" title="${jmxMetricsSnapshot.getExactBrokerLogSize(b.id)}">${jmxMetricsSnapshot.getFormattedBrokerLogSize(b.id)}</td>
                            <#else>
                                <td class="text-right text-muted">-</td>
                            </#if>
                        </#if>
                    </tr>
                </#list>
                </tbody>
            </table>
        </div>
    </div>

    <div id="topics">
        <h3><i class="fa fa-database"></i> Topics&nbsp;&nbsp;&nbsp;<a href="<@spring.url '/consumers'/>"><i class="fa fa-users"></i> Consumers</a>&nbsp;&nbsp;&nbsp;<a href="<@spring.url '/acl'/>"><i class="fa fa-lock"></i> ACLs</a></h3>
        <div class="table-responsive topics-table-wrap">
            <table id="topics-table" class="table table-bordered table-hover"
                   <#if (jmxMetricsEnabled!false) && (jmxDefaultSortByMessageRate!true)>data-default-sort-col="6" data-default-sort-dir="desc"</#if>>
                <thead>
                <tr>
                    <th class="sortable" data-sort-type="text" data-default-dir="asc">
                        Name <i class="fa fa-sort sort-icon"></i>

                        <span style="font-weight:normal;">
                                &nbsp;<INPUT id='filter' size=20 NAME='searchRow' title='Just type to filter the rows'>&nbsp;
                            <span id="rowCount"></span>
                        </span>
                    </th>
                    <th class="sortable text-right" data-sort-type="number" data-default-dir="desc">
                        Partitions
                        <a title="Number of partitions in the topic"
                           data-toggle="tooltip" data-placement="top" href="#"
                        ><i class="fa fa-question-circle"></i></a>
                        <i class="fa fa-sort sort-icon"></i>
                    </th>
                    <th class="sortable text-right" data-sort-type="number" data-default-dir="asc">
                        Replicas
                        <a title="Replication factor (number of replicas per partition; highlighted in yellow when equal to 1)"
                           data-toggle="tooltip" data-placement="top" href="#"
                        ><i class="fa fa-question-circle"></i></a>
                        <i class="fa fa-sort sort-icon"></i>
                    </th>
                    <th class="sortable text-right" data-sort-type="number" data-default-dir="asc">
                        % Preferred
                        <a title="Percent of partitions where the preferred broker has been assigned leadership"
                           data-toggle="tooltip" data-placement="top" href="#"
                        ><i class="fa fa-question-circle"></i></a>
                        <i class="fa fa-sort sort-icon"></i>
                    </th>
                    <th class="sortable text-right" data-sort-type="number" data-default-dir="desc">
                        # Under-replicated
                        <a title="Number of partition replicas that are not in sync with the primary partition"
                           data-toggle="tooltip" data-placement="top" href="#"
                        ><i class="fa fa-question-circle"></i></a>
                        <i class="fa fa-sort sort-icon"></i>
                    </th>
                    <th class="sortable text-center" data-sort-type="text" data-default-dir="desc">
                        Custom Config <i class="fa fa-sort sort-icon"></i>
                    </th>
                    <#if (jmxMetricsEnabled!false)>
                        <th class="sortable text-right" data-sort-type="number" data-default-dir="desc">
                            Producer Message/Sec
                            <a title="1-minute incoming message rate (JMX MessagesInPerSec summed across brokers)"
                               data-toggle="tooltip" data-placement="top" href="#"
                            ><i class="fa fa-question-circle"></i></a>
                            <i class="fa fa-sort sort-icon"></i>
                        </th>
                        <th class="sortable text-right" data-sort-type="number" data-default-dir="desc">
                            Bytes In/Sec
                            <a title="1-minute incoming byte rate (JMX BytesInPerSec summed across brokers)"
                               data-toggle="tooltip" data-placement="top" href="#"
                            ><i class="fa fa-question-circle"></i></a>
                            <i class="fa fa-sort sort-icon"></i>
                        </th>
                        <th class="sortable text-right" data-sort-type="number" data-default-dir="desc">
                            Bytes Out/Sec
                            <a title="1-minute outgoing byte rate (JMX BytesOutPerSec summed across brokers)"
                               data-toggle="tooltip" data-placement="top" href="#"
                            ><i class="fa fa-question-circle"></i></a>
                            <i class="fa fa-sort sort-icon"></i>
                        </th>
                        <th class="sortable text-right" data-sort-type="number" data-default-dir="desc">
                            Size
                            <a title="Total log disk size across all replicas of this topic (DescribeLogDirs)"
                               data-toggle="tooltip" data-placement="top" href="#"
                            ><i class="fa fa-question-circle"></i></a>
                            <i class="fa fa-sort sort-icon"></i>
                        </th>
                    </#if>
                </tr>
                </thead>
                <tbody>
                <#if topics?size == 0>
                    <tr>
                        <td colspan="${(jmxMetricsEnabled!false)?then(10, 6)}">No topics available</td>
                    </tr>
                </#if>
                <#list topics as t>
                    <#assign minReplicas = -1>
                    <#assign maxReplicas = -1>
                    <#list t.partitions as p>
                        <#assign rCount = p.replicas?size>
                        <#if minReplicas lt 0 || rCount lt minReplicas><#assign minReplicas = rCount></#if>
                        <#if rCount gt maxReplicas><#assign maxReplicas = rCount></#if>
                    </#list>
                    <tr class="dataRow">
                        <td><a href="<@spring.url '/topic/${t.name}'/>">${t.name}</a></td>
                        <td class="text-right topic-numeric" data-sort-value="${t.partitions?size?c}">${t.partitions?size}</td>
                        <#if minReplicas lte 0>
                            <td class="text-right text-muted" data-sort-value="-1">-</td>
                        <#elseif minReplicas == 1>
                            <td class="text-right topic-numeric text-warning font-weight-bold" data-sort-value="${minReplicas?c}" title="Single replica: no fault tolerance if a broker fails"><#if minReplicas == maxReplicas>1<#else>1-${maxReplicas}</#if></td>
                        <#else>
                            <td class="text-right topic-numeric" data-sort-value="${minReplicas?c}"><#if minReplicas == maxReplicas>${minReplicas}<#else>${minReplicas}-${maxReplicas}</#if></td>
                        </#if>
                        <td class="text-right topic-numeric<#if t.preferredReplicaPercent lt 1.0> warning</#if>" data-sort-value="${t.preferredReplicaPercent?c}">${t.preferredReplicaPercent?string.percent}</td>
                        <td class="text-right topic-numeric<#if t.underReplicatedPartitions?size gt 0> warning</#if>" data-sort-value="${t.underReplicatedPartitions?size?c}">${t.underReplicatedPartitions?size}</td>
                        <td class="text-center"><@template.yn t.config?size gt 0/></td>
                        <#if (jmxMetricsEnabled!false)>
                            <#if jmxMetricsSnapshot?? && jmxMetricsSnapshot.anyBrokerReachable>
                                <#assign tm = jmxMetricsSnapshot.getMetricsForTopic(t.name)>
                                <td class="text-right topic-numeric" data-sort-value="${tm.messagesInPerSec.oneMinuteRate?c}" title="${tm.messagesInPerSec.tooltip}">${tm.messagesInPerSec.formattedOneMinuteDecimal}</td>
                                <td class="text-right topic-numeric" data-sort-value="${tm.bytesInPerSec.oneMinuteRate?c}" title="${tm.bytesInPerSec.tooltip}">${tm.bytesInPerSec.formattedOneMinuteRate}</td>
                                <td class="text-right topic-numeric" data-sort-value="${tm.bytesOutPerSec.oneMinuteRate?c}" title="${tm.bytesOutPerSec.tooltip}">${tm.bytesOutPerSec.formattedOneMinuteRate}</td>
                            <#else>
                                <td class="text-right text-muted" data-sort-value="-1">-</td>
                                <td class="text-right text-muted" data-sort-value="-1">-</td>
                                <td class="text-right text-muted" data-sort-value="-1">-</td>
                            </#if>
                            <#if jmxMetricsSnapshot?? && (jmxMetricsSnapshot.getTopicLogSizeBytes(t.name))??>
                                <td class="text-right topic-numeric topic-size-cell" data-sort-value="${jmxMetricsSnapshot.getTopicLogSizeBytes(t.name)?c}" title="${jmxMetricsSnapshot.getExactTopicLogSize(t.name)}">${jmxMetricsSnapshot.getFormattedTopicLogSize(t.name)}</td>
                            <#else>
                                <td class="text-right text-muted" data-sort-value="-1">-</td>
                            </#if>
                        </#if>
                    </tr>
                </#list>
                </tbody>
            </table>
        </div>
        <#if topicCreateEnabled>
            <a class="btn btn-outline-light" href="<@spring.url '/topic/create'/>">
                <i class="fa fa-plus"></i> New
            </a>
        </#if>
    </div>
</div>

<@template.footer/>

<script>
    $(document).ready(function () {
        $('#filter').focus();

        <#if filter??>
        $('#filter').val('${filter}');
        </#if>
        $('[data-toggle="tooltip"]').tooltip()
    });
</script>
