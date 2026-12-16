"""Derive state program actions from two published Federal Register inputs."""

from pathlib import Path
from typing import ClassVar

from spicy_regs.pipelines.rollups.base import RollupPipeline, make_rollup_app
from spicy_regs.transforms.build_state_program_approvals import FAMILY, INPUTS, OUTPUT, build_state_program_approvals


class StateProgramApprovalsRollup(RollupPipeline):
    """Pin both the Register and the separately acquired body collection. No new publisher reads."""

    name: ClassVar[str] = FAMILY
    inputs: ClassVar[tuple[str, ...]] = INPUTS
    output: ClassVar[str] = OUTPUT

    def build(self, output_dir: Path) -> Path:
        return build_state_program_approvals(output_dir)


app = make_rollup_app(StateProgramApprovalsRollup)

if __name__ == "__main__":
    app()
