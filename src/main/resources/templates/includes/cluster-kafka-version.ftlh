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
<#if clusterVersion?? && clusterVersion.isAvailable()>
    <tr>
        <td><i class="fa fa-tag"></i>&nbsp;&nbsp;Kafka version</td>
        <td<#if clusterVersion.isMixedVersions()> class="warning"</#if> title="${clusterVersion.tooltip!''}">
            <strong>${clusterVersion.primaryVersion}</strong>
            <#if clusterVersion.isMixedVersions()>
                <span class="badge badge-warning ml-1">mixed</span>
            </#if>
            <#if clusterVersion.secondaryDetail??>
                <span class="text-muted ml-2">(${clusterVersion.secondaryDetail})</span>
            </#if>
        </td>
    </tr>
</#if>
