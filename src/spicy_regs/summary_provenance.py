"""Who wrote a ``bill_summaries`` or ``diff_summaries`` row, as the public ``source_type`` column states it.

The builder rows keep their spicy-docs contract, whose ``model`` column names what produced the text. A row this
repository derives without a model names its method there instead, and ``source_type`` is read from it. Every
other value is a model id, so a text nobody has declared official can only be labelled ``ai_generated``.
"""

from __future__ import annotations

OFFICIAL_CRS = "official_crs"
STRUCTURAL_DIFF = "structural_diff"
AI_GENERATED = "ai_generated"

#: ``model`` of a row holding the Congressional Research Service's own published text.
CRS_METHOD = "crs-official-summary"
#: ``model`` of a row counted from ``section_diff_items``.
STRUCTURE_METHOD = "section-diff-structure"

METHOD_SOURCE_TYPES = {CRS_METHOD: OFFICIAL_CRS, STRUCTURE_METHOD: STRUCTURAL_DIFF}


def summary_source_type(method: object) -> str:
    """The ``source_type`` of a row whose ``model`` is ``method``; a row naming no producer is refused."""
    if not isinstance(method, str) or not method.strip():
        raise ValueError("a summary row must name the method or model that produced it")
    return METHOD_SOURCE_TYPES.get(method, AI_GENERATED)
