"""Fire emergency dispatch streaming protocol parser and escalation circuit breaker."""

from .coordinator import CoordinatorConfig, FireDispatchCoordinator
from .http_api import FireDispatchHttpServer, create_http_server

__all__ = [
    "CoordinatorConfig",
    "FireDispatchCoordinator",
    "FireDispatchHttpServer",
    "create_http_server",
]

__version__ = "0.1.0"
