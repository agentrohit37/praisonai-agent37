"""Agent37 sandbox backend for PraisonAI."""

from ._api import Agent37Error
from .sandbox import Agent37Sandbox

__version__ = "0.1.0"
__all__ = ["Agent37Error", "Agent37Sandbox"]
