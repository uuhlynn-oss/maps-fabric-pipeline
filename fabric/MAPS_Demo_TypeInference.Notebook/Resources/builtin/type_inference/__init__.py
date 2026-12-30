"""File-level, sample-based type inference for MAPS Bronze data."""

from .inference_rules import infer_data_type

__all__ = ["infer_data_type"]
