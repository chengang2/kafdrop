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
<#if topicDistributionHelper?? && topic?? && topic.partitions?size gt 0>
    <#assign brokerDistribution = topicDistributionHelper.summarize(topic)>
    <#if brokerDistribution?size gt 0>
        <div id="topic-broker-distribution" class="mb-4">
            <h3>Partitions by Broker</h3>
            <table id="topic-broker-distribution-table" class="table table-bordered table-sm table-hover" style="max-width: 780px;">
                <thead>
                <tr>
                    <th>Broker</th>
                    <th class="text-right">Leader Partitions</th>
                    <th class="text-right">Total Replicas</th>
                    <th>Replica Partition IDs</th>
                </tr>
                </thead>
                <tbody>
                <#list brokerDistribution as bd>
                    <tr>
                        <td class="text-nowrap"><a href="<@spring.url '/broker/${bd.brokerId}'/>">Broker ${bd.brokerId}</a></td>
                        <td class="text-right text-nowrap<#if bd.isLeaderSkewed()> text-warning font-weight-bold</#if>" title="Leader partition IDs: ${bd.leaderPartitionIds}">${bd.leaderCount} <span class="text-muted">(${bd.leaderSharePercent})</span></td>
                        <td class="text-right text-nowrap<#if bd.isReplicaSkewed()> text-warning font-weight-bold</#if>">${bd.replicaCount} <span class="text-muted">(${bd.replicaSharePercent})</span></td>
                        <td class="small" style="word-break: break-word;">${bd.replicaPartitionIds}</td>
                    </tr>
                </#list>
                </tbody>
            </table>
        </div>
    </#if>
</#if>
