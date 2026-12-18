"""Device-fleet emulator for StratoFlow.

Replays real air-quality readings (or a synthetic fallback) from a fleet of
virtual sensors, with configurable fault injection and a ground-truth manifest
so the downstream pipeline's correctness can be measured, not assumed.
"""

from emulator.models import Reading
from emulator.chaos import ChaosConfig, ChaosEngine

__all__ = ["Reading", "ChaosConfig", "ChaosEngine"]
