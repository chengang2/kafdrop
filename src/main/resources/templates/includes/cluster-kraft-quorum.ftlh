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
<#if kraftQuorum?? && kraftQuorum.available>
    <tr>
        <td><i class="fa fa-sitemap"></i>&nbsp;&nbsp;KRaft quorum</td>
        <td <#if kraftQuorum.leaderId lt 0>class="warning"</#if>>
            Active controller: <strong><#if kraftQuorum.leaderId gte 0>Node ${kraftQuorum.leaderId}<#else>None (electing)</#if></strong><#if kraftQuorum.leaderEndpoint??> <span class="text-muted">(${kraftQuorum.leaderEndpoint})</span></#if>
            &nbsp;|&nbsp;
            Leader epoch: <strong>${kraftQuorum.leaderEpoch}</strong>
            &nbsp;|&nbsp;
            Voters: <#if kraftQuorum.voterEndpoints?size == 0><strong>${kraftQuorum.formattedVoters}</strong><#else><#list kraftQuorum.voterIds as vId><strong>${vId}</strong><#if (kraftQuorum.getEndpointForNode(vId))??> <span class="text-muted">(${kraftQuorum.getEndpointForNode(vId)})</span></#if><#if vId_has_next>, </#if></#list></#if>
            <#if kraftQuorum.observerIds?size gt 0>
                &nbsp;|&nbsp;
                Observers: ${kraftQuorum.formattedObservers}
            </#if>
            <span class="text-muted ml-2">(updated ${kraftQuorum.formattedLastUpdated})</span>
        </td>
    </tr>
</#if>
