"""Data Engineering Agent backend.

``de_agent.agent`` is the pure domain engine (no web framework imports); the remaining
subpackages form the FastAPI control plane that exposes it.
"""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("de-agent-backend")
except PackageNotFoundError:  # running from a source checkout without installation
    __version__ = "0.0.0"

__all__ = ["__version__"]
