function setLocalFileStoreCollapsed(shard, collapsed) {
    shard.classList.toggle('local-filestore-collapsed', collapsed);
    shard.querySelectorAll('.local-filestore-cell').forEach(function(cell) {
        // Browser search still finds text of cell hidden this way.
        if (collapsed) {
            cell.setAttribute('hidden', 'until-found');
        } else {
            cell.removeAttribute('hidden');
        }
    });
}

function setLocalFileStoresCollapsed(row, collapsed) {
    var shard = row.nextElementSibling;
    while (shard && shard.classList.contains('tablesorter-childRow')) {
        setLocalFileStoreCollapsed(shard, collapsed);
        shard = shard.nextElementSibling;
    }
    row.classList.toggle('local-filestores-open', !collapsed);
}

function getLocalFileStores() {
    return document.querySelector('table.local-filestores');
}

// Stripes rows that are on screen.
function stripeLocalFileStores(body) {
    var visible = 0;
    Array.prototype.forEach.call(body.rows, function(row) {
        var hidden = row.classList.contains('filtered') ||
            row.classList.contains('local-filestore-collapsed');
        if (!hidden) {
            ++visible;
        }
        row.classList.toggle('local-stripe', !hidden && visible % 2 === 0);
    });
}

// Browser lays out change of many rows much faster when rows are detached.
function changeLocalFileStores(change) {
    var table = getLocalFileStores();
    var body = table.tBodies[0];
    // Table of node with no local tablets has no body.
    if (!body) {
        return;
    }
    table.removeChild(body);
    try {
        change(body);
        stripeLocalFileStores(body);
    } finally {
        table.appendChild(body);
    }
}

// Page comes with all rows shown, so it is readable without this script.
document.addEventListener('DOMContentLoaded', function() {
    changeLocalFileStores(function(body) {
        var shards = body.querySelectorAll('tr.tablesorter-childRow');
        shards.forEach(function(shard) {
            setLocalFileStoreCollapsed(shard, true);
            // Sorter sets this class too, but page may come without sorter.
            var main = shard.previousElementSibling;
            if (!main.classList.contains('tablesorter-childRow')) {
                main.classList.add('tablesorter-hasChildRow');
            }
        });
    });
});

document.addEventListener('click', function(event) {
    var row = event.target.closest(
        'table.local-filestores tr.tablesorter-hasChildRow');
    if (!row || event.target.closest('a')) {
        return;
    }
    // Click that ends text selection is not toggle.
    if (String(window.getSelection())) {
        return;
    }
    setLocalFileStoresCollapsed(row, row.classList.contains('local-filestores-open'));
    stripeLocalFileStores(row.parentNode);
});

function toggleAllLocalFileStores() {
    changeLocalFileStores(function(body) {
        var main = 'tr.tablesorter-hasChildRow';
        var closed = body.querySelector(main + ':not(.local-filestores-open)');
        body.querySelectorAll(main).forEach(function(row) {
            setLocalFileStoresCollapsed(row, !closed);
        });
    });
}

// Browser search found text in collapsed shard row.
document.addEventListener('beforematch', function(event) {
    var row = event.target.closest(
        'table.local-filestores tr.tablesorter-childRow');
    while (row && row.classList.contains('tablesorter-childRow')) {
        row = row.previousElementSibling;
    }
    if (row) {
        setLocalFileStoresCollapsed(row, false);
        stripeLocalFileStores(row.parentNode);
    }
});

if (window.jQuery && $.tablesorter) {
    // Runs after sorter set up table: sorter asked for ready event first.
    $(function() {
        var table = getLocalFileStores();
        // Sorter does not set up table with no rows.
        if (!table.config) {
            return;
        }
        // Stripes of sorter make browser restyle long table very slowly.
        $.tablesorter.removeWidget(table, 'zebra');
        // Filter keeps filesystem whose main row or any shard row matches.
        table.config.widgetOptions.filter_childRows = true;
        table.config.widgetOptions.filter_childByColumn = true;
        // Sorter keeps filterEnd on table, so document does not see it.
        $(table).on('filterEnd sortEnd', function() {
            stripeLocalFileStores(table.tBodies[0]);
        });
    });
}
