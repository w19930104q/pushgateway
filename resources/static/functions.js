// Namespace.
var pushgateway = {};

pushgateway.labels = {};
pushgateway.panel = null;
pushgateway.groups = [];
pushgateway.pendingManagementGroup = null;
pushgateway.cleanupDays = 30;

pushgateway.switchToMetrics = function(){
    $('#metrics-div').show();
    $('#groups-div').hide();
    $('#status-div').hide();
    $('#metrics-li').addClass('active');
    $('#groups-li').removeClass('active');
    $('#status-li').removeClass('active');
}

pushgateway.switchToGroups = function(){
    $('#metrics-div').hide();
    $('#groups-div').show();
    $('#status-div').hide();
    $('#metrics-li').removeClass('active');
    $('#groups-li').addClass('active');
    $('#status-li').removeClass('active');
    pushgateway.loadGroups();
}

pushgateway.switchToStatus = function(){
    $('#metrics-div').hide();
    $('#groups-div').hide();
    $('#status-div').show();
    $('#metrics-li').removeClass('active');
    $('#groups-li').removeClass('active');
    $('#status-li').addClass('active');
}

pushgateway.showDelModal = function(labels, labelsEncoded, panelID, event){
    event.stopPropagation(); // Don't trigger accordion collapse.
    pushgateway.pendingManagementGroup = null;
    pushgateway.labels = labelsEncoded;
    pushgateway.panel = $('#' + panelID).parent();

    var components = [];
    for (var ln in labels) {
	components.push(ln + '="' + labels[ln] + '"')
    }
    
    $('#del-modal-msg').text(
	'Do you really want to delete all metrics of group {' + components.join(', ') + '}?'
    );
    $('#del-modal').modal('show');
}

pushgateway.showDelAllModal = function(){
    if (!$('button#del-all').hasClass('disabled')) {
        $('#del-modal-all-msg').text(
            'Do you really want to delete all metrics from all metric groups?'
        );
        $('#del-all-modal').modal('show');
    }
}

pushgateway.apiBase = function(){
    var prefix = document.body.getAttribute('data-route-prefix') || '';
    if (prefix === '.') {
        prefix = '';
    }
    if (prefix === '') {
        // Relative URLs also work when the UI is served from a route prefix
        // represented as "." by the server-rendered template.
        return 'api/v1';
    }
    return prefix.replace(/\/+$/, '') + '/api/v1';
};

pushgateway.formatLabelNames = function(labels){
    return Object.keys(labels || {}).sort(function(a, b){
        if (a === 'job') return -1;
        if (b === 'job') return 1;
        return a.localeCompare(b);
    });
};

pushgateway.formatLabelsText = function(labels){
    return pushgateway.formatLabelNames(labels).map(function(name){
        return name + '="' + labels[name] + '"';
    }).join(', ');
};

pushgateway.formatAge = function(seconds){
    if (!isFinite(seconds) || seconds < 0) {
        return 'unknown';
    }
    if (seconds < 60) {
        return 'just now';
    }
    if (seconds < 3600) {
        return Math.floor(seconds / 60) + ' minutes ago';
    }
    if (seconds < 86400) {
        return Math.floor(seconds / 3600) + ' hours ago';
    }
    var days = seconds / 86400;
    if (days < 60) {
        return days.toFixed(days < 10 ? 1 : 0) + ' days ago';
    }
    return (days / 30).toFixed(1) + ' months ago';
};

pushgateway.showGroupsMessage = function(message, type){
    var $message = $('#groups-message');
    if (!message) {
        $message.hide().removeClass('alert-success alert-danger alert-warning').empty();
        return;
    }
    $message.removeClass('alert-success alert-danger alert-warning')
        .addClass('alert-' + (type || 'info'))
        .text(message)
        .show();
};

pushgateway.errorMessage = function(xhr, fallback){
    if (xhr && xhr.responseJSON && xhr.responseJSON.error) {
        return xhr.responseJSON.error;
    }
    if (xhr && xhr.responseText) {
        return xhr.responseText;
    }
    return fallback;
};

pushgateway.loadGroups = function(){
    $('#groups-tbody').html('<tr><td colspan="5" class="text-muted">Loading groups…</td></tr>');
    $.ajax({
        url: pushgateway.apiBase() + '/groups',
        method: 'GET',
        dataType: 'json'
    }).done(function(response){
        if (!response || response.status !== 'success') {
            pushgateway.renderGroups([]);
            pushgateway.showGroupsMessage((response && response.error) || 'Failed to load groups.', 'danger');
            return;
        }
        pushgateway.renderGroups(response.data || []);
    }).fail(function(xhr){
        pushgateway.renderGroups([]);
        pushgateway.showGroupsMessage(
            'Failed to load groups: ' + pushgateway.errorMessage(xhr, xhr.statusText),
            'danger'
        );
    });
};

pushgateway.renderGroups = function(groups){
    pushgateway.groups = groups || [];
    var $tbody = $('#groups-tbody').empty();

    if (pushgateway.groups.length === 0) {
        $tbody.append($('<tr>').append(
            $('<td colspan="5" class="text-muted">').text('No metric groups.')
        ));
    }

    pushgateway.groups.forEach(function(group, index){
        var $row = $('<tr>').attr('data-group-key-base64', group.key_base64 || '');
        var $keyCell = $('<td>');

        pushgateway.formatLabelNames(group.labels).forEach(function(name){
            var badgeClass = name === 'job' ? 'badge-warning' :
                (name === 'instance' ? 'badge-primary' : 'badge-info');
            $keyCell.append($('<span class="badge ' + badgeClass + ' mr-1 mb-1">')
                .text(name + '="' + (group.labels[name] == null ? '' : group.labels[name]) + '"'));
        });
        if (group.key_base64) {
            $keyCell.append($('<div class="text-muted small mt-1 font-monospace">')
                .text('key: ' + group.key_base64));
        }

        var lastPush = new Date(group.last_push_time);
        var $lastPushCell = $('<td>').append($('<div>').text(lastPush.toLocaleString()));
        $lastPushCell.append($('<div class="text-muted small">')
            .text(pushgateway.formatAge(group.age_seconds)));

        var statusClass = group.last_push_successful ? 'badge-success' : 'badge-danger';
        var statusText = group.last_push_successful ? 'Successful' : 'Failed';
        var $statusCell = $('<td>').append($('<span class="badge ' + statusClass + '">').text(statusText));

        var $actionsCell = $('<td class="text-right">').append(
            $('<button type="button" class="btn btn-xs btn-danger" data-delete-group="' + index + '">Delete</button>')
        );

        $row.append($keyCell, $('<td class="text-right">').text(group.metric_count), $lastPushCell, $statusCell, $actionsCell);
        $tbody.append($row);
    });

    $('#groups-loaded-at').text('Loaded at ' + new Date().toLocaleTimeString());
};

pushgateway.removeDetailedGroupCard = function(keyBase64){
    if (!keyBase64) {
        return;
    }
    $('#job-accordion > .card[data-group-key-base64="' + keyBase64 + '"]').remove();
    if ($('#del-all-counter').length) {
        pushgateway.decreaseDelAllCounter();
    }
};

pushgateway.deleteManagementGroup = function(group){
    $.ajax({
        url: pushgateway.apiBase() + '/groups',
        method: 'DELETE',
        contentType: 'application/json; charset=utf-8',
        data: JSON.stringify({labels: group.labels})
    }).done(function(){
        $('#del-modal').modal('hide');
        pushgateway.pendingManagementGroup = null;
        pushgateway.removeDetailedGroupCard(group.key_base64);
        pushgateway.loadGroups();
        pushgateway.showGroupsMessage(
            'Deleted group {' + pushgateway.formatLabelsText(group.labels) + '}.',
            'success'
        );
    }).fail(function(xhr){
        $('#del-modal').modal('hide');
        pushgateway.pendingManagementGroup = null;
        pushgateway.showGroupsMessage(
            'Deleting group failed: ' + pushgateway.errorMessage(xhr, xhr.statusText),
            'danger'
        );
    });
};

pushgateway.confirmCleanup = function(){
    var days = pushgateway.cleanupDays;
    var $button = $('#cleanup-modal .btn-warning').prop('disabled', true);
    $.ajax({
        url: pushgateway.apiBase() + '/groups/cleanup',
        method: 'POST',
        contentType: 'application/json; charset=utf-8',
        data: JSON.stringify({older_than_days: days})
    }).done(function(response){
        $('#cleanup-modal').modal('hide');
        if (!response || response.status !== 'success') {
            pushgateway.showGroupsMessage((response && response.error) || 'Cleanup failed.', 'danger');
            return;
        }
        var result = response.data || {};
        (result.groups || []).forEach(function(group){
            pushgateway.removeDetailedGroupCard(group.key_base64);
        });
        if ($('#del-all-counter').length && result.deleted_groups) {
            var current = parseInt($('#del-all-counter').text(), 10);
            pushgateway.setDelAllCounter(Math.max(0, (isNaN(current) ? 0 : current) - result.deleted_groups));
        }
        pushgateway.loadGroups();
        pushgateway.showGroupsMessage(
            'Cleanup complete: deleted ' + result.deleted_groups + ' of ' + result.scanned_groups +
            ' groups last updated before ' + new Date(result.cutoff).toLocaleString() + '.',
            'success'
        );
    }).fail(function(xhr){
        $('#cleanup-modal').modal('hide');
        pushgateway.showGroupsMessage(
            'Batch cleanup failed: ' + pushgateway.errorMessage(xhr, xhr.statusText),
            'danger'
        );
    }).always(function(){
        $button.prop('disabled', false);
    });
};

pushgateway.deleteGroup = function(){
    if (pushgateway.pendingManagementGroup) {
        pushgateway.deleteManagementGroup(pushgateway.pendingManagementGroup);
        return;
    }
    var pathElements = [];
    for (var ln in pushgateway.labels) {
	if (ln != 'job') {
	    pathElements.push(encodeURIComponent(ln+'@base64'));
	    // Always add a padding '=' to ensure empty label values work.
	    pathElements.push(encodeURIComponent(pushgateway.labels[ln]+'='));
	}
    }
    var groupPath = pathElements.join('/');
    if (groupPath.length > 0) {
	groupPath = '/' + groupPath;
    }
    
    $.ajax({
	type: 'DELETE',
	url: 'metrics/job@base64/' + encodeURIComponent(pushgateway.labels['job']) + groupPath,
	success: function(data, textStatus, jqXHR) {
	    pushgateway.panel.remove();
        pushgateway.decreaseDelAllCounter();
	    $('#del-modal').modal('hide');
	},
	error: function(jqXHR, textStatus, error) {
	    alert('Deleting metric group failed: ' + error);
	}
    });
}

pushgateway.deleteAllGroup = function(){
    $.ajax({
        type: 'PUT',
        url: 'api/v1/admin/wipe',
        success: function(data, textStatus, jqXHR) {
            $('div').each(function() {
                id = $(this).attr("id");
                if (typeof id != 'undefined' && id.match(/^group-panel-[0-9]{1,}$/)) {
                    $(this).parent().remove();
                }
            });
            pushgateway.setDelAllCounter(0);
            $('#del-all-modal').modal('hide');
        },
        error: function(jqXHR, textStatus, error) {
            alert('Deleting all metric groups failed: ' + error);
        }
    });
}

pushgateway.decreaseDelAllCounter = function(){
    var counter = parseInt($('span#del-all-counter').text());
    pushgateway.setDelAllCounter(--counter);
}

pushgateway.setDelAllCounter = function(n){
    $('span#del-all-counter').text(n);
    if (n <= 0) {
        pushgateway.disableDelAllGroupButton();
        return;
    }
    pushgateway.enableDelAllGroupButton();
}

pushgateway.enableDelAllGroupButton = function(){
    $('button#del-all').removeClass('disabled');
}

pushgateway.disableDelAllGroupButton = function(){
    $('button#del-all').addClass('disabled');
}

$(function () {
    $('#refresh-groups').on('click', function(){
        pushgateway.loadGroups();
    });

    $('#cleanup-form').on('submit', function(event){
        event.preventDefault();
        var days = parseFloat($('#cleanup-days').val());
        if (!isFinite(days) || days <= 0) {
            pushgateway.showGroupsMessage('Enter a positive number of days.', 'danger');
            return;
        }
        pushgateway.cleanupDays = days;
        $('#cleanup-modal-msg').text(
            'Delete every group whose last update is more than ' + days +
            ' day(s) ago? This operation cannot be undone.'
        );
        $('#cleanup-modal').modal('show');
    });

    $('#groups-tbody').on('click', 'button[data-delete-group]', function(){
        var index = parseInt($(this).attr('data-delete-group'), 10);
        var group = pushgateway.groups[index];
        if (!group) {
            return;
        }
        pushgateway.pendingManagementGroup = group;
        $('#del-modal-msg').text(
            'Do you really want to delete all metrics of group {' +
            pushgateway.formatLabelsText(group.labels) + '}?'
        );
        $('#del-modal').modal('show');
    });

    $('div.collapse').on('show.bs.collapse', function (event) {
	$(this).prev().find('span.toggle-icon')
	    .removeClass('glyphicon-collapse-down')
	    .addClass('glyphicon-collapse-up');
	event.stopPropagation();

	sessionStorage.setItem("coll_" + this.id, true);
    })
    $('div.collapse').on('hide.bs.collapse', function (event) {
	$(this).prev().find('span.toggle-icon')
	    .removeClass('glyphicon-collapse-up')
	    .addClass('glyphicon-collapse-down');
	event.stopPropagation();

	sessionStorage.setItem("coll_" + this.id, false);
    })

    $("div.collapse").each(function() {
	if (sessionStorage.getItem("coll_" + this.id) == "true") {
	    $(this).collapse("show");
	}
    });
})
