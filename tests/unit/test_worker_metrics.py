from app.worker.poller import start_metrics_server


def test_metrics_server_disabled_for_non_positive_port() -> None:
    assert start_metrics_server(0) is False
    assert start_metrics_server(-1) is False
