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
<@template.header "Consumer: ${consumer.groupId}"/>

<#setting number_format="0">

<h2>Kafka Consumer: ${consumer.groupId}</h2>

<div class="container-fluid pl-0">
    <div id="overview">
        <h3>Overview</h3>
        <table class="table table-bordered overview">
            <tbody>
            <#if consumerDetail??>
                <tr>
                    <td>State</td>
                    <td><span class="badge ${consumerDetail.stateBadgeClass}">${consumerDetail.state}</span></td>
                </tr>
                <tr>
                    <td>Members</td>
                    <td>${consumerDetail.memberCount}</td>
                </tr>
                <#if consumerDetail.coordinatorId??>
                    <tr>
                        <td>Coordinator</td>
                        <td>
                            <a href="<@spring.url '/broker/${consumerDetail.coordinatorId}'/>">Broker ${consumerDetail.coordinatorId}</a><#if consumerDetail.coordinatorEndpoint??> <span class="text-muted">(${consumerDetail.coordinatorEndpoint})</span></#if>
                        </td>
                    </tr>
                </#if>
                <#if consumerDetail.partitionAssignor??>
                    <tr>
                        <td>Assignor</td>
                        <td>${consumerDetail.partitionAssignor}</td>
                    </tr>
                </#if>
            </#if>
            <tr>
                <td>Topics</td>
                <td>${consumer.topics?size}</td>
            </tr>
            </tbody>
        </table>
    </div>

    <#if consumerDetail?? && consumerDetail.members?size gt 0>
        <div id="consumer-members" class="mb-4">
            <h3><@template.toggleLink target="#consumer-members-table" anchor="consumer-members-table" /> Active Members (${consumerDetail.memberCount})</h3>
            <div id="consumer-members-table" class="table-responsive">
                <table class="table table-bordered table-sm table-hover">
                    <thead>
                    <tr>
                        <th>Client ID</th>
                        <th>Host</th>
                        <th>Member ID</th>
                        <th class="text-right">Partitions</th>
                        <th>Assigned Partitions</th>
                    </tr>
                    </thead>
                    <tbody>
                    <#list consumerDetail.members as m>
                        <tr>
                            <td>${m.clientId}</td>
                            <td class="text-nowrap">${m.host}</td>
                            <td class="text-muted small" style="word-break: break-all;">${m.memberId}</td>
                            <td class="text-right">${m.assignedPartitionCount}</td>
                            <td class="small" style="word-break: break-word;">${m.assignedPartitionsSummary}</td>
                        </tr>
                    </#list>
                    </tbody>
                </table>
            </div>
        </div>
    </#if>

    <div id="topics">
        <#list consumer.topics as consumerTopic>
            <#assign tableId='topic-${consumerTopic_index}-table'>
            <h3><@template.toggleLink target="#${tableId}" anchor='${tableId}' /> Topic: <a
                        href="<@spring.url '/topic/${consumerTopic.topic}'/>">${consumerTopic.topic}</a></h3>
            <div id="${tableId}">
                <p>
                <table class="table table-bordered table-sm table-hover">
                    <thead>
                    <tr>
                        <th>Partition</th>
                        <th>First Offset</th>
                        <th>Last Offset</th>
                        <th>Consumer Offset</th>
                        <th>Lag</th>
                        <#if consumerDetail??>
                            <th>Consumer Instance Owner</th>
                        </#if>
                    </tr>
                    </thead>
                    <tbody>
                    <#assign topicHasExpiredOffset = false>
                    <#list consumerTopic.partitions as p>
                        <#assign isExpiredOffset = (p.firstOffset gte 0 && p.offset lt p.firstOffset)>
                        <#if isExpiredOffset><#assign topicHasExpiredOffset = true></#if>
                        <tr>
                            <td>${p.partitionId}</td>
                            <td>${p.firstOffset}</td>
                            <td>${p.size}</td>
                            <td<#if isExpiredOffset> class="text-danger" title="Committed offset is behind First Offset (expired past log retention)"</#if>>${p.offset}</td>
                            <td<#if isExpiredOffset> class="text-danger font-weight-bold" title="Committed offset is behind First Offset (expired past log retention)"<#elseif p.lag gt 0> class="text-warning font-weight-bold"</#if>>${p.lag}</td>
                            <#if consumerDetail??>
                                <#if (consumerDetail.getOwner(consumerTopic.topic, p.partitionId))??>
                                    <#assign owner = consumerDetail.getOwner(consumerTopic.topic, p.partitionId)>
                                    <td class="text-nowrap" title="${owner.tooltip}">${owner.displayOwner}</td>
                                <#else>
                                    <td class="text-muted">-</td>
                                </#if>
                            </#if>
                        </tr>
                    </#list>
                    <tr>
                        <td colspan="4"><b>Combined lag</b></td>
                        <td<#if topicHasExpiredOffset> class="text-danger font-weight-bold" title="One or more partitions have committed offset behind First Offset (log retention)"<#elseif consumerTopic.lag gt 0> class="text-warning font-weight-bold"</#if>><b>${consumerTopic.lag}</b></td>
                        <#if consumerDetail??>
                            <td></td>
                        </#if>
                    </tr>
                    </tbody>
                </table>
                </p>
            </div>
        </#list>
    </div>
</div>

<@template.footer/>
