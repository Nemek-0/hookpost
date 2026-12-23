"""Воркер доставки: отдельный процесс, масштабируется горизонтально."""

from app.worker.poller import run_poller

__all__ = ["run_poller"]
