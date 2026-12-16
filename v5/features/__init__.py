"""V5 features module — per-second feature aggregation from the
post-translator MboMsg stream.

Public surface:
    FeatureFrame        — per-second feature row (frame.py)
    OfiAccumulator      — 1-second OFI bucketing with §16.1 6-term decomposition (ofi.py)
    OfiBar              — emitted 1-second OFI bucket (ofi.py)
    FeaturePipeline     — assembles FeatureFrames end-to-end (pipeline.py)
"""
from v5.features.frame import FeatureFrame
from v5.features.ofi import OfiAccumulator, OfiBar
from v5.features.pipeline import FeaturePipeline

__all__ = [
    "FeatureFrame",
    "OfiAccumulator",
    "OfiBar",
    "FeaturePipeline",
]
