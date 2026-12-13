from evaluate import find_alerts, parse_windows

GOOD = ('{"category":"W1","WindowEnd":"2026-12-12T05:00:10Z","EventVolume":33,'
        '"AvgMetricValue":0.80,"MaxLatencyMs":90000}\n'
        '{"category":"W2","WindowEnd":"2026-12-12T05:00:10Z","EventVolume":34,'
        '"AvgMetricValue":0.40,"MaxLatencyMs":70000}\n')


def test_alert_only_above_threshold():
    rows, errors = parse_windows(GOOD)
    assert errors == []
    assert [r["category"] for r in find_alerts(rows)] == ["W1"]


def test_bad_lines_are_reported_not_fatal():
    rows, errors = parse_windows(GOOD + "not json\n" + '{"category":"W3"}\n')
    assert len(rows) == 2 and len(errors) == 2


def test_array_format_is_supported():
    rows, _ = parse_windows("[" + GOOD.strip().replace("}\n{", "},{") + "]")
    assert len(rows) == 2


if __name__ == "__main__":
    test_alert_only_above_threshold()
    test_bad_lines_are_reported_not_fatal()
    test_array_format_is_supported()
    print("all tests passed")