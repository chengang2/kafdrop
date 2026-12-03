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
<#import "/spring.ftl" as spring />
<#import "lib/template.ftlh" as template>
<@template.header "Consumers">
    <style type="text/css">
        #consumers-toolbar {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            justify-content: space-between;
            gap: 12px;
            margin-bottom: 12px;
        }

        #consumers-toolbar .filter-group {
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 12px;
        }

        #consumerFilter {
            border: 1px solid #444;
            color: white;
            background-color: #222;
            padding: 4px 8px;
            min-width: 280px;
        }

        #consumerFilter:focus {
            outline: #00f0fe auto 2px;
        }

        .consumer-topics-list {
            list-style: none;
            margin: 0;
            padding: 0;
        }

        .consumer-topics-list li {
            line-height: 1.5;
            word-break: break-word;
        }

        #consumers-table td.consumer-group-cell {
            word-break: break-all;
            min-width: 180px;
        }

        #consumers-table th.sortable {
            cursor: pointer;
            user-select: none;
            white-space: nowrap;
        }

        #consumers-table th.sortable .sort-icon {
            margin-left: 5px;
            opacity: 0.45;
        }

        #consumers-table th.sortable.sort-active .sort-icon {
            opacity: 1;
            color: #00f0fe;
        }
    </style>
</@template.header>

<script src="<@spring.url '/js/consumer-table.js'/>"></script>

<#setting number_format="0">
<div>
    <h2>
        <i class="fa fa-users"></i> Consumers
        <a id="refreshConsumersBtn" class="btn btn-outline-light btn-sm float-right mt-1" href="<@spring.url '/consumers?refresh=true'/>">
            <i class="fa fa-refresh"></i> Refresh
        </a>
    </h2>

    <div id="consumers-summary">
        <table class="table table-bordered">
            <tbody>
            <tr>
                <td><i class="fa fa-users"></i>&nbsp;&nbsp;Total consumer groups</td>
                <td>
                    ${consumerSnapshot.totalConsumerCount}
                    <span class="text-muted ml-2">(active: ${consumerSnapshot.activeConsumerCount} | updated ${consumerSnapshot.formattedLastUpdated})</span>
                </td>
            </tr>
            <tr>
                <td><i class="fa fa-exclamation-triangle"></i>&nbsp;&nbsp;Lagging consumer groups</td>
                <td <#if consumerSnapshot.laggingConsumerCount gt 0>class="warning"</#if>>
                    ${consumerSnapshot.laggingConsumerCount}
                    <#if consumerSnapshot.clusterTotalLag gt 0>
                        <span class="ml-2">(combined lag: <strong>${consumerSnapshot.formattedClusterTotalLag}</strong>)</span>
                    </#if>
                    <#if consumerSnapshot.expiredOffsetConsumerCount gt 0>
                        <span class="text-danger font-weight-bold ml-2" title="Consumer groups with committed offset behind First Offset (log retention)">(${consumerSnapshot.expiredOffsetConsumerCount} behind retention)</span>
                    </#if>
                </td>
            </tr>
            </tbody>
        </table>
    </div>

    <div id="consumers-toolbar">
        <div class="filter-group">
            <label for="consumerFilter" class="mb-0">Search:</label>
            <input id="consumerFilter" type="text"
                   placeholder="Filter by group, state, or topic (!term to exclude)"
                   title="Space-separated AND filter; prefix with '!' to exclude"
                   value="${filter!''}"/>
            <span id="consumerRowCount" class="text-muted"></span>
            <label class="mb-0 ml-2" style="cursor: pointer;">
                <input id="onlyLagging" type="checkbox"/> Only lag &gt; 0
            </label>
        </div>
    </div>

    <div id="consumers-overview">
        <table id="consumers-table" class="table table-bordered"
               data-default-sort-col="4" data-default-sort-dir="desc">
            <thead>
            <tr>
                <th class="sortable" data-sort-type="text" data-default-dir="asc">
                    Consumer <i class="fa fa-sort sort-icon"></i>
                </th>
                <th class="sortable" data-sort-type="text" data-default-dir="asc">
                    State <i class="fa fa-sort sort-icon"></i>
                </th>
                <th class="sortable text-right" data-sort-type="number" data-default-dir="desc">
                    Members
                    <a title="Number of active members currently in this consumer group"
                       data-toggle="tooltip" data-placement="top" href="#"
                    ><i class="fa fa-question-circle"></i></a>
                    <i class="fa fa-sort sort-icon"></i>
                </th>
                <th class="sortable text-right" data-sort-type="number" data-default-dir="desc">
                    Topics <i class="fa fa-sort sort-icon"></i>
                </th>
                <th class="sortable text-right" data-sort-type="number" data-default-dir="desc" data-sort-expired-first="true">
                    Total Lag
                    <a title="Sum of partition lag across all topics with committed offsets (sorted by expired-offset anomalies first, then lag; yellow: normal lag; red: committed offset behind First Offset / log retention)"
                       data-toggle="tooltip" data-placement="top" href="#"
                    ><i class="fa fa-question-circle"></i></a>
                    <i class="fa fa-sort sort-icon"></i>
                </th>
                <th class="sortable" data-sort-type="text" data-default-dir="asc">
                    Topics it consumes from <i class="fa fa-sort sort-icon"></i>
                </th>
            </tr>
            </thead>
            <tbody>
            <#if consumers?size == 0>
                <tr class="empty-row">
                    <td colspan="6">No consumer groups available</td>
                </tr>
            <#else>
                <#list consumers as c>
                    <tr class="consumer-row"
                        data-has-lag="${(c.hasLag || c.hasExpiredOffset)?string('true', 'false')}"
                        data-has-expired="${c.hasExpiredOffset?string('true', 'false')}">
                        <td class="consumer-group-cell" data-sort-value="${c.groupId}">
                            <#if c.hasCommittedOffsets>
                                <a href="<@spring.url '/consumer/${c.groupId}'/>">${c.groupId}</a>
                            <#else>
                                <span title="No committed offsets available">${c.groupId}</span>
                            </#if>
                        </td>
                        <td data-sort-value="${c.state}" title="Group type: ${c.type}">
                            <span class="badge ${c.stateBadgeClass}">${c.state}</span>
                        </td>
                        <td class="text-right" data-sort-value="${c.memberCount?c}">${c.memberCount}</td>
                        <td class="text-right" data-sort-value="${c.topicCount?c}">${c.topicCount}</td>
                        <td class="text-right<#if c.lagCssClass?has_content> ${c.lagCssClass}</#if>"<#if c.hasExpiredOffset> title="${c.expiredOffsetTooltip}"</#if> data-sort-value="${c.sortLagValue?c}">
                            ${c.formattedTotalLag}
                        </td>
                        <td data-sort-value="<#list c.topics as t>${t.topic}<#if t_has_next> </#if></#list>">
                            <#if c.topics?size == 0>
                                <span class="text-muted">No committed offsets</span>
                            <#else>
                                <ul class="consumer-topics-list">
                                    <#list c.topics as t>
                                        <li>
                                            <a href="<@spring.url '/topic/${t.topic}'/>">${t.topic}</a>:
                                            <span<#if t.lagCssClass?has_content> class="${t.lagCssClass}"</#if><#if t.hasExpiredOffset> title="${t.expiredOffsetTooltip}"</#if>>${t.summaryLabel}</span>
                                        </li>
                                    </#list>
                                </ul>
                            </#if>
                        </td>
                    </tr>
                </#list>
            </#if>
            </tbody>
        </table>
    </div>
</div>

<@template.footer/>

<script>
    $(document).ready(function () {
        $('#consumerFilter').focus();
        $('[data-toggle="tooltip"]').tooltip();
        $('#refreshConsumersBtn').on('click', function () {
            var $btn = $(this);
            $btn.addClass('disabled').attr('aria-disabled', 'true');
            $btn.find('i.fa-refresh').addClass('fa-spin');
        });
    });
</script>
