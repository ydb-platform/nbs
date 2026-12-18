function setLocalShardCollapsed(shard, collapsed) {
    shard.classList.toggle('local-shard-collapsed', collapsed);
    shard.querySelectorAll('.local-shard-cell').forEach(function(cell) {
        if (collapsed) {
            cell.setAttribute('hidden', 'until-found');
        } else {
            cell.removeAttribute('hidden');
        }
    });
}

function setLocalShardsMark(row, open) {
    var arrow = '\u25B8';
    if (open) {
        arrow = '\u25BE';
    }
    row.querySelectorAll('.local-shards-mark').forEach(function(mark) {
        mark.textContent = arrow;
    });
    row.classList.toggle('local-shards-open', open);
}

function setLocalShardsCollapsed(row, collapsed) {
    var shard = row.nextElementSibling;
    while (shard && shard.classList.contains('tablesorter-childRow')) {
        setLocalShardCollapsed(shard, collapsed);
        shard = shard.nextElementSibling;
    }
    setLocalShardsMark(row, !collapsed);
}

function toggleLocalShards(row) {
    setLocalShardsCollapsed(row, row.classList.contains('local-shards-open'));
}

function toggleAllLocalShards(button) {
    var open = button.textContent === 'Expand all';
    var rows = document.querySelectorAll('table.local-filestores tbody > tr');
    rows.forEach(function(row) {
        if (!row.classList.contains('tablesorter-childRow')) {
            setLocalShardsCollapsed(row, !open);
        }
    });

    if (open) {
        button.textContent = 'Collapse all';
    } else {
        button.textContent = 'Expand all';
    }
}

// Browser search found text in collapsed shard row.
document.addEventListener('beforematch', function(event) {
    var row = event.target.closest('tr.tablesorter-childRow');
    while (row && row.classList.contains('tablesorter-childRow')) {
        row = row.previousElementSibling;
    }
    if (row) {
        setLocalShardsCollapsed(row, false);
    }
});

// Column filter of sorter hides main row together with its shard rows.
// Show each row by its own text instead.
function showFilteredLocalFileStores(table) {
    var filters = $.tablesorter.getFilters(table).map(function(filter) {
        return (filter || '').toLowerCase();
    });
    var active = filters.some(function(filter) { return filter; });

    var main = null;
    var open = false;
    table.querySelectorAll('tbody > tr').forEach(function(row) {
        var cells = row.children;
        var match = filters.every(function(filter, column) {
            // Sorter returns one more entry than table has columns.
            if (!filter || column >= cells.length) {
                return true;
            }
            var text = cells[column].textContent.toLowerCase();
            return text.indexOf(filter) >= 0;
        });

        if (row.classList.contains('tablesorter-childRow')) {
            var shown = active && match;
            row.classList.toggle('filtered', active && !match);
            setLocalShardCollapsed(row, !shown);
            open = open || shown;
            return;
        }

        if (main) {
            setLocalShardsMark(main, open);
        }
        main = row;
        open = false;
        row.classList.toggle('filtered', !match);
    });
    if (main) {
        setLocalShardsMark(main, open);
    }
}

if (window.jQuery) {
    // Sorter filters rows right after filterStart, in same task.
    $(document).on('filterStart', 'table.local-filestores', function() {
        var table = this;
        setTimeout(function() { showFilteredLocalFileStores(table); }, 0);
    });
}
