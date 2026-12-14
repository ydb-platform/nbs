function diagnosticsRenderTable(container, title, columns, rows, controls, onChange, sortKey) {
    var heading = document.createElement('div');
    heading.className = 'diagnostics-table-heading';

    var titleElement = document.createElement('h3');
    titleElement.textContent = title;
    heading.appendChild(titleElement);

    var controlsElement = document.createElement('div');
    controlsElement.className = 'diagnostics-table-controls';
    (controls || []).forEach(function(control) {
        var label = document.createElement('label');
        label.className = 'diagnostics-control';
        label.textContent = control.label + ': ';

        var select = document.createElement('select');
        select.className = 'form-control input-sm';
        control.options.forEach(function(option) {
            var optionElement = document.createElement('option');
            optionElement.value = option.value;
            optionElement.textContent = option.label;
            optionElement.selected = option.value === control.value;
            select.appendChild(optionElement);
        });
        select.addEventListener('change', function() {
            control.setValue(select.value);
            onChange();
        });
        label.appendChild(select);
        controlsElement.appendChild(label);
    });
    heading.appendChild(controlsElement);
    container.appendChild(heading);

    if (!rows || rows.length === 0) {
        var empty = document.createElement('div');
        empty.className = 'diagnostics-empty';
        empty.textContent = '(no data)';
        container.appendChild(empty);
        return;
    }

    var table = document.createElement('table');
    table.className = 'table table-bordered table-striped diagnostics-table';
    var head = table.createTHead().insertRow();
    columns.forEach(function(column) {
        var th = document.createElement('th');
        th.textContent = column.title;
        if (column.key === sortKey) {
            var underline = document.createElement('u');
            underline.textContent = column.title;
            th.textContent = '';
            th.appendChild(underline);
            th.setAttribute('aria-sort', 'descending');
        }
        head.appendChild(th);
    });

    var highlightedRows = Math.floor(rows.length * 0.3);
    rows.forEach(function(row, index) {
        var tr = table.insertRow();
        if (index < highlightedRows) {
            tr.className = index === 0
                ? 'diagnostics-highlight diagnostics-highlight-first'
                : 'diagnostics-highlight';
        }
        columns.forEach(function(column) {
            var td = tr.insertCell();
            var value = row[column.key];
            td.textContent = value === undefined || value === null ? '' : value;
        });
    });
    container.appendChild(table);
}

function diagnosticsRenderExplanation(container, title, explanation) {
    var paragraph = document.createElement('p');
    var label = document.createElement('strong');
    var underline = document.createElement('u');
    underline.textContent = title;
    label.appendChild(underline);
    paragraph.appendChild(label);
    paragraph.appendChild(document.createTextNode(' ' + explanation));
    container.appendChild(paragraph);
}

function diagnosticsInit(tabletId) {
    var content = document.getElementById('diagnostics-content');
    var refresh = document.getElementById('diagnostics-refresh');
    var status = document.getElementById('diagnostics-status');
    var latestRequest = 0;
    var settings = {
        topLoaded: '10',
        sortBy: 'load',
        topAccessed: '10',
        slowestNodes: '10',
        slowestRequests: '10',
        slowestShards: '10'
    };
    var topOptions = [5, 10, 20, 50, 100, 500].map(function(value) {
        return {value: String(value), label: String(value)};
    });
    var sortOptions = [
        {value: 'load', label: 'Load'},
    ];

    function control(label, key, options) {
        return {
            label: label,
            value: settings[key],
            options: options,
            setValue: function(value) { settings[key] = value; }
        };
    }

    function load() {
        var requestId = ++latestRequest;
        refresh.disabled = true;
        status.textContent = 'Loading...';
        var url = window.location.pathname + '?TabletID=' + encodeURIComponent(tabletId)
            + '&action=diagnostics&getContent=1'
            + '&topLoaded=' + encodeURIComponent(settings.topLoaded)
            + '&sortBy=' + encodeURIComponent(settings.sortBy)
            + '&topAccessed=' + encodeURIComponent(settings.topAccessed)
            + '&slowestNodes=' + encodeURIComponent(settings.slowestNodes)
            + '&slowestRequests=' + encodeURIComponent(settings.slowestRequests)
            + '&slowestShards=' + encodeURIComponent(settings.slowestShards);

        fetch(url)
            .then(function(response) { return response.json(); })
            .then(function(data) {
                if (requestId !== latestRequest) {
                    return;
                }
                content.textContent = '';
                if (data.error) {
                    var error = document.createElement('div');
                    error.className = 'alert alert-danger';
                    error.textContent = data.error;
                    content.appendChild(error);
                    return;
                }

                diagnosticsRenderTable(content, 'Shard stats', [
                    {key: 'rank', title: '#'}, {key: 'shard_id', title: 'Shard'},
                    {key: 'load', title: 'Load'}, {key: 'suffer', title: 'Suffer'},
                    {key: 'used_blocks', title: 'Used blocks'},
                    {key: 'total_blocks', title: 'Total blocks'},
                    {key: 'nodes', title: 'Nodes'}], data.shards, [
                        control('Top', 'topLoaded', topOptions),
                        control('Sort by', 'sortBy', sortOptions)
                    ], load, settings.sortBy);
                diagnosticsRenderExplanation(content, 'Load',
                    'estimates shard demand relative to the configured SSD or HDD performance profile. '
                    + 'If the performance profile has no throughput configured, '
                    + 'load is the ratio of observed requests per second (rps) to expected rps of the profile, multiplied by 1000. '
                    + 'Otherwise it is (observed rps / expected rps) + (observed throughput / expected throughput) × 1000. '
                    + 'For data requests, throughput is measured in bytes per second; for ListNodes, in returned entries per second.');
                diagnosticsRenderTable(content, 'Node access stats', [
                    {key: 'rank', title: '#'}, {key: 'shard_id', title: 'Shard'},
                    {key: 'node_id', title: 'Node'}, {key: 'node_type', title: 'Type'},
                    {key: 'requests', title: 'Requests'},
                    {key: 'access_score', title: 'Access score'},
                    {key: 'last_accessed', title: 'Last accessed'}], data.node_access, [
                        control('Top', 'topAccessed', topOptions)
                    ], load, 'access_score');
                diagnosticsRenderExplanation(content, 'Access score',
                    'measures how frequently and recently a node is accessed. '
                    + 'It is given by: score = previous score × 2^(-elapsed / half-life) + 1, '
                    + 'where elapsed is the time since the previous access and half-life is configured by NodeAccessCountHalfLife. '
                    + 'The displayed score also decays up to the time the stats are collected.');
                diagnosticsRenderTable(content, 'Node latency stats', [
                    {key: 'rank', title: '#'}, {key: 'shard_id', title: 'Shard'},
                    {key: 'node_id', title: 'Node'}, {key: 'node_type', title: 'Type'},
                    {key: 'request_type', title: 'Request type'},
                    {key: 'requests', title: 'Requests'},
                    {key: 'avg_decayed_us', title: 'Avg decayed (us)'},
                    {key: 'normalized_avg_us', title: 'Normalized avg (us)'},
                    {key: 'total_decayed_us', title: 'Total decayed (us)'},
                    {key: 'total_us', title: 'Total (us)'},
                    {key: 'last_accessed', title: 'Last accessed'}], data.node_latency, [
                        control('Top', 'slowestNodes', topOptions)
                    ], load, 'normalized_avg_us');
                diagnosticsRenderExplanation(content, 'Normalized avg',
                    'is the average latency adjusted toward the mean for other requests of the same type, '
                    + 'so a small number of slow requests has less influence on the ranking. '
                    + 'It is calculated as ((total latency + 20 × prior mean) / (request count + 20)) × decay factor. '
                    + 'The prior mean excludes this row but falls back to this row\'s mean when no other requests are available. '
                    + 'The decay factor is 2^(-elapsed / NodeLatencyHalfLife).');
                diagnosticsRenderTable(content, 'Request latency stats', [
                    {key: 'rank', title: '#'}, {key: 'shard_id', title: 'Shard'},
                    {key: 'request_type', title: 'Request type'},
                    {key: 'requests', title: 'Requests'},
                    {key: 'avg_decayed_us', title: 'Avg decayed (us)'},
                    {key: 'total_decayed_us', title: 'Total decayed (us)'},
                    {key: 'total_us', title: 'Total (us)'},
                    {key: 'last_accessed', title: 'Last accessed'}], data.request_latency, [
                        control('Top', 'slowestRequests', topOptions)
                    ], load, 'total_decayed_us');
                diagnosticsRenderExplanation(content, 'Total decayed',
                    'is the sum of decayed total latencies for the tracked node entries of this request type within this shard. '
                    + 'Each entry contributes total latency × 2^(-elapsed / NodeLatencyHalfLife), '
                    + 'equivalently its decayed average latency × request count.');
                diagnosticsRenderTable(content, 'Shard latency stats', [
                    {key: 'rank', title: '#'}, {key: 'shard_id', title: 'Shard'},
                    {key: 'requests', title: 'Requests'},
                    {key: 'avg_decayed_us', title: 'Avg decayed (us)'},
                    {key: 'total_decayed_us', title: 'Total decayed (us)'},
                    {key: 'total_us', title: 'Total (us)'},
                    {key: 'last_accessed', title: 'Last accessed'}], data.shard_latency, [
                        control('Top', 'slowestShards', topOptions)
                    ], load, 'total_decayed_us');
                diagnosticsRenderExplanation(content, 'Total decayed',
                    'is the sum of decayed total latencies across all tracked node and request type entries in this shard. '
                    + 'Each entry contributes total latency × 2^(-time since its last access / NodeLatencyHalfLife), '
                    + 'equivalently its decayed average latency × request count.');

                (data.warnings || []).forEach(function(warning) {
                    var item = document.createElement('div');
                    item.className = 'diagnostics-warning';
                    item.textContent = warning;
                    content.appendChild(item);
                });
            })
            .catch(function(error) {
                if (requestId !== latestRequest) {
                    return;
                }
                content.textContent = '';
                var item = document.createElement('div');
                item.className = 'alert alert-danger';
                item.textContent = 'Failed to load diagnostics: ' + error;
                content.appendChild(item);
            })
            .then(function() {
                if (requestId !== latestRequest) {
                    return;
                }
                refresh.disabled = false;
                status.textContent = '';
            });
    }

    refresh.addEventListener('click', load);
    load();
}
