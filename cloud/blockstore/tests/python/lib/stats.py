from __future__ import print_function

import re
import requests


PROCESS_CRITICAL_EVENT_PREFIXES = (
    'AppCriticalEvents/',
    'AppImpossibleEvents/',
    'DiskAgentCriticalEvents/',
)


# Read critical-event sensor names from the log in one streaming pass.
def _read_logged_critical_events(log_file):
    pattern = re.compile(r'CRITICAL_EVENT:([^:\s]+)')
    events = set()
    with open(log_file) as log:
        for line in log:
            if match := pattern.search(line):
                events.add(match.group(1))
    return events


def apply_filters(stat_filter, labels):
    if stat_filter is None:
        return False
    if isinstance(stat_filter, str):
        return labels.find(stat_filter) >= 0
    for f in stat_filter:
        res = apply_filters(f, labels)
        if res:
            return True
    return False


def dump_stats(url, stat_filter, out, debug_out, critical_events_log_path):
    r = requests.get(url, timeout=10)
    r.raise_for_status()

    j = r.json()
    sensors = j["sensors"]
    logged_events = None
    for sensor in sensors:
        label_map = sensor["labels"]
        labels = "/".join(sorted(
            ["%s:%s" % (x, y) for x, y in label_map.items()]))
        if apply_filters(stat_filter, labels) is False:
            continue

        value = sensor["value"]
        if "histogram" not in label_map:
            canonical_value = (value != 0)
            name = label_map.get('sensor', '')
            # Keep events from intervals whose values were replaced by zero.
            if name == 'PreconditionFailed' or name.startswith(
                    PROCESS_CRITICAL_EVENT_PREFIXES):
                if critical_events_log_path is None:
                    raise ValueError(
                        f'critical_events_log_path is required for {name}')
                if logged_events is None:
                    logged_events = _read_logged_critical_events(
                        critical_events_log_path)
                canonical_value = name in logged_events
            print("%s=%s" % (labels, canonical_value), file=out)
        print("%s=%s" % (labels, value), file=debug_out)
