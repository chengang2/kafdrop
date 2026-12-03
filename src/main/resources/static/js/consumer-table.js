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

$(document).ready(function () {
    var $table = $('#consumers-table');
    if ($table.length === 0) {
        return;
    }

    var $headers = $table.find('thead th.sortable');
    var $tbody = $table.find('tbody');
    var $filterInput = $('#consumerFilter');
    var $onlyLagging = $('#onlyLagging');
    var $rowCount = $('#consumerRowCount');

    var currentCol = -1;
    var currentDir = 'asc';

    function getCellValue($row, colIndex, sortType) {
        var $cell = $row.children('td').eq(colIndex);
        var raw = $cell.attr('data-sort-value');
        if (raw === undefined) {
            raw = $cell.text();
        }
        raw = $.trim(String(raw));
        if (sortType === 'number') {
            var num = parseFloat(raw.replace(/,/g, ''));
            return isNaN(num) ? -Infinity : num;
        }
        return raw.toLowerCase();
    }

    function updateHeaderIcons(colIndex, dir) {
        $headers.each(function () {
            var $th = $(this);
            var idx = $th.index();
            var $icon = $th.find('.sort-icon');
            $th.removeClass('sort-active');
            $icon.removeClass('fa-sort fa-sort-asc fa-sort-desc');
            if (idx === colIndex) {
                $th.addClass('sort-active');
                $icon.addClass(dir === 'asc' ? 'fa-sort-asc' : 'fa-sort-desc');
            } else {
                $icon.addClass('fa-sort');
            }
        });
    }

    function sortByColumn(colIndex, dir) {
        var $th = $table.find('thead th').eq(colIndex);
        if ($th.length === 0) {
            return;
        }
        var sortType = $th.attr('data-sort-type') || 'text';
        var sortExpiredFirst = $th.attr('data-sort-expired-first') === 'true';
        var rows = $tbody.children('tr.consumer-row').get();
        if (rows.length <= 1) {
            currentCol = colIndex;
            currentDir = dir;
            updateHeaderIcons(colIndex, dir);
            return;
        }

        var factor = dir === 'asc' ? 1 : -1;
        rows.sort(function (a, b) {
            var $a = $(a);
            var $b = $(b);
            if (sortExpiredFirst) {
                var expA = $a.attr('data-has-expired') === 'true' ? 1 : 0;
                var expB = $b.attr('data-has-expired') === 'true' ? 1 : 0;
                if (expA !== expB) {
                    return (expA - expB) * factor;
                }
            }
            var valA = getCellValue($a, colIndex, sortType);
            var valB = getCellValue($b, colIndex, sortType);

            if (valA < valB) {
                return -1 * factor;
            }
            if (valA > valB) {
                return 1 * factor;
            }
            // Stable alphabetical tie-breaker by consumer group ID (column 0)
            if (colIndex !== 0) {
                var nameA = getCellValue($a, 0, 'text');
                var nameB = getCellValue($b, 0, 'text');
                if (nameA < nameB) {
                    return -1;
                }
                if (nameA > nameB) {
                    return 1;
                }
            }
            return 0;
        });

        $.each(rows, function (_, row) {
            $tbody.append(row);
        });

        currentCol = colIndex;
        currentDir = dir;
        updateHeaderIcons(colIndex, dir);
    }

    function applyFilter() {
        var query = $.trim($filterInput.val() || '').toLowerCase();
        var onlyLag = $onlyLagging.is(':checked');
        var tokens = query.length > 0 ? query.split(/\s+/) : [];
        var includeTerms = [];
        var excludeTerms = [];

        for (var i = 0; i < tokens.length; i++) {
            var token = tokens[i];
            if (token.charAt(0) === '!') {
                var ex = token.substring(1);
                if (ex.length > 0) {
                    excludeTerms.push(ex);
                }
            } else if (token.length > 0) {
                includeTerms.push(token);
            }
        }

        var $rows = $tbody.children('tr.consumer-row');
        var total = $rows.length;
        var visible = 0;

        $rows.each(function () {
            var $row = $(this);
            var show = true;

            if (onlyLag && $row.attr('data-has-lag') !== 'true') {
                show = false;
            }

            if (show && (includeTerms.length > 0 || excludeTerms.length > 0)) {
                var rowText = $row.text().toLowerCase();
                for (var j = 0; j < includeTerms.length; j++) {
                    if (rowText.indexOf(includeTerms[j]) === -1) {
                        show = false;
                        break;
                    }
                }
                if (show) {
                    for (var k = 0; k < excludeTerms.length; k++) {
                        if (rowText.indexOf(excludeTerms[k]) !== -1) {
                            show = false;
                            break;
                        }
                    }
                }
            }

            $row.css('display', show ? '' : 'none');
            if (show) {
                visible++;
            }
        });

        if (total === 0) {
            $rowCount.text('(0)');
        } else if (visible === total) {
            $rowCount.text('(' + total + ')');
        } else {
            $rowCount.text('(' + visible + ' / ' + total + ')');
        }
    }

    $headers.on('click', function (e) {
        if ($(e.target).closest('input, a, label').length > 0) {
            return;
        }
        var colIndex = $(this).index();
        var defaultDir = $(this).attr('data-default-dir') || 'asc';
        var nextDir = (currentCol === colIndex)
            ? (currentDir === 'asc' ? 'desc' : 'asc')
            : defaultDir;
        sortByColumn(colIndex, nextDir);
    });

    $filterInput.on('input keyup', applyFilter);
    $onlyLagging.on('change', applyFilter);

    var defaultSortColAttr = $table.attr('data-default-sort-col');
    if (defaultSortColAttr !== undefined && defaultSortColAttr !== '') {
        var defaultCol = parseInt(defaultSortColAttr, 10);
        var defaultDir = $table.attr('data-default-sort-dir') || 'desc';
        if (!isNaN(defaultCol)) {
            sortByColumn(defaultCol, defaultDir);
        }
    }

    applyFilter();
});
