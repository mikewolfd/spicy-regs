"""Derive state program actions from two published Federal Register inputs."""

from collections.abc import Mapping
from os import getenv
from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import ResumeRefusedError, RollupPipeline, make_rollup_app
from spicy_regs.sources import publication
from spicy_regs.transforms.build_state_program_approvals import FAMILY, INPUTS, OUTPUT, build_state_program_approvals


class StateProgramApprovalsRollup(RollupPipeline):
    """Pin both the Register and the separately acquired body collection. No new publisher reads."""

    name: ClassVar[str] = FAMILY
    inputs: ClassVar[tuple[str, ...]] = INPUTS
    output: ClassVar[str] = OUTPUT

    # The generic rollup allows legacy bare Parquet URLs. For this derived table
    # both inputs must come from the same selected publication, even on resume.
    _families: ClassVar = dict(zip(INPUTS, ("federal-register", "federal-register-bodies"), strict=True))

    def _prime(self, output_dir: Path, snapshot: Mapping | None = None) -> dict[str, dict]:
        if getenv("R2_PUBLIC_URL") or not self.skip_upload:
            for key, family in self._families.items():
                owner = publication.table_owner(snapshot or publication.empty_index(), key)
                if not owner or owner[0] != family:
                    raise RuntimeError(f"Missing selected {family} input {key}")
        return super()._prime(output_dir, snapshot)

    def _validate_resumed_candidate(self, gen_dir: Path, artifact) -> None:
        if getenv("R2_PUBLIC_URL") or not self.skip_upload:
            parents = artifact.root["spec"].get("parents", {})
            for key, family in self._families.items():
                parent = parents.get(key, {})
                if parent.get("family") != family or not parent.get("artifactDigest"):
                    raise ResumeRefusedError(f"Missing selected {family} input {key} in retained candidate")

    def build(self, output_dir: Path) -> Path:
        return build_state_program_approvals(output_dir)


app = make_rollup_app(StateProgramApprovalsRollup)

if __name__ == "__main__":
    app()
