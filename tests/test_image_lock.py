"""The server image installs uv.lock's versions of every runtime package, and its build checks that it did.

Round 6 found the container running pydantic 2.13 while the lock and every test ran 2.12.5: the Dockerfile pinned
mcp and duckdb and left their dependencies to pip (corpora/mcp-chaos-2026-10-02/round6/phase3-review.md, item 1).
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

ROOT = Path(__file__).parents[1]
DOCKERFILE = ROOT / "deploy/cloudflare/Dockerfile"


def _lock_pins():
    spec = importlib.util.spec_from_file_location("lock_pins", ROOT / "deploy/cloudflare/lock_pins.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_image_installs_its_runtime_under_the_locks_constraints_and_checks_the_result():
    """Every pip install in the image is constrained by the lock or installs the project alone, and the build checks."""
    commands = " ".join(DOCKERFILE.read_text(encoding="utf-8").replace("\\\n", " ").splitlines())
    installs = re.findall(r"pip install ([^&;]*)", commands)
    assert installs, "the image installs nothing with pip"
    for arguments in installs:
        assert "-c " in arguments or arguments.split()[-1] == ".", arguments
        # A version or extra named here would bypass the lock: an extra's packages are not locked.
        assert not re.search(r"[=<>\[]", arguments.replace("-c ", "")), arguments
    assert "lock_pins.py check" in commands


def test_the_constraints_are_the_locked_versions_of_the_validation_packages():
    pins = dict(line.split("==") for line in _lock_pins().constraints(ROOT / "uv.lock").splitlines())
    assert (pins["pydantic"], pins["pydantic-core"], pins["mcp"], pins["duckdb"]) == ("2.12.5", "2.41.5", "2.2.0", "1.5.5")


def test_an_environment_installed_from_the_lock_passes_the_check():
    """This test environment is uv's frozen install of the same lock, so the image's check must accept it."""
    module = _lock_pins()
    assert module.mismatches(module.locked(ROOT / "uv.lock"), module.installed()) == []


def test_the_check_names_a_package_at_another_version_and_one_the_lock_does_not_hold():
    module = _lock_pins()
    installed = {"pydantic": "2.13.0", "uvloop": "0.21.0", "pip": "25.0", "mcp": "2.2.0"}
    assert module.mismatches(module.locked(ROOT / "uv.lock"), installed) == [
        "pydantic 2.13.0 is installed; uv.lock holds 2.12.5",
        "uvloop 0.21.0 is installed, and uv.lock does not hold it",
    ]


def test_refspec_is_separately_pinned_and_optional_in_the_local_environment():
    module = _lock_pins()
    locked = module.locked(ROOT / "uv.lock")
    assert "refspec" not in locked
    assert module.mismatches(locked, {}) == []
    assert module.mismatches(locked, {"refspec": "0.1.0.dev33"}) == []
    assert module.mismatches(locked, {"refspec": "0.1.0.dev29"}) == [
        "refspec 0.1.0.dev29 is installed; the vendored wheel pins 0.1.0.dev33",
    ]


def test_wheel_verification_refuses_modified_bytes_and_symlinks(tmp_path):
    module = _lock_pins()
    wheel = ROOT / "vendor/refspec-0.1.0.dev33-py3-none-any.whl"
    command = ["lock_pins.py", "verify-wheel"]
    assert module.main([*command, str(wheel)]) == 0
    wrong = tmp_path / wheel.name
    wrong.write_bytes(wheel.read_bytes() + b"tampered")
    assert module.main([*command, str(wrong)]) == 1
    wrong.unlink()
    wrong.symlink_to(wheel)
    assert module.main([*command, str(wrong)]) == 1
    assert module.main([*command, str(wheel.with_name("refspec-0.1.0.dev29-py3-none-any.whl"))]) == 1
    assert module.main(["lock_pins.py", "unknown", str(wheel)]) == 2


def test_image_verifies_the_wheel_before_pip_installs_it():
    wheel = "/app/vendor/refspec-0.1.0.dev33-py3-none-any.whl"
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    assert dockerfile.index(f"lock_pins.py verify-wheel {wheel}") < dockerfile.index(
        f"pip install --no-deps -c /app/lock/constraints.txt {wheel}"
    ) < dockerfile.index("lock_pins.py check /app/lock/uv.lock")


def test_image_uses_multistage_build_without_duplicate_source_or_wheels_in_runtime_stage():
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    stages = dockerfile.split("FROM python:3.12-slim")
    assert len(stages) == 3, "Expected builder + runtime stages"
    builder_stage, runtime_stage = stages[1], stages[2]
    assert "AS builder" in builder_stage
    assert "AS runtime" in runtime_stage
    assert "COPY --from=builder /usr/local/lib/python3.12/site-packages" in runtime_stage
    assert "COPY --from=builder /usr/local/bin/uvicorn" in runtime_stage
    for duplicated in ("COPY src ", "COPY data_dictionary ", "COPY packaging ", "COPY vendor/"):
        assert duplicated not in runtime_stage
    # Final runtime stage still verifies lock pins and live MCP runtime checks.
    assert "lock_pins.py check /app/lock/uv.lock" in runtime_stage
    assert "runtime_readers.py" in runtime_stage
    assert "refspec_smoke.py" in runtime_stage


def test_dockerfile_and_lock_pins_match_vendored_citations_wheel():
    import hashlib
    import tomllib

    module = _lock_pins()
    req = module.local_wheel_requirement(ROOT / "uv.lock", "spicy-docs-citations").strip()
    wheel_rel, hash_flag = req.split(" --hash=sha256:")
    wheel = ROOT / wheel_rel
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert wheel_rel == project["tool"]["uv"]["sources"]["spicy-docs-citations"]["path"]
    assert wheel.is_file()
    assert hashlib.sha256(wheel.read_bytes()).hexdigest() == hash_flag
    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    assert f"COPY {wheel_rel} /app/vendor/" in dockerfile


def test_image_pins_the_resolver_only_and_uses_the_owners_locked_person_reader():
    import hashlib
    import tomllib

    module = _lock_pins()
    req = module.local_wheel_requirement(ROOT / "uv.lock", "spicy-docs-persons").strip()
    wheel_rel, hash_flag = req.split(" --hash=sha256:")
    wheel = ROOT / wheel_rel
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert wheel_rel == project["tool"]["uv"]["sources"]["spicy-docs-persons"]["path"]
    assert wheel.is_file()
    assert hashlib.sha256(wheel.read_bytes()).hexdigest() == hash_flag
    dockerfile = " ".join(DOCKERFILE.read_text().replace("\\\n", " ").split())
    assert f"COPY {wheel_rel} /app/vendor/" in dockerfile
    assert "lock_pins.py local-wheel /app/lock/uv.lock spicy-docs-persons" in dockerfile
    persons_version = module.locked(ROOT / "uv.lock")["spicy-docs-persons"]
    assert f"assert RUNTIME == ['name-normalize@2', '{persons_version}'," in dockerfile
    assert re.search(r"ARG ENTITY_SOURCE=https://raw\.githubusercontent\.com/mikewolfd/spicyentities/[0-9a-f]{40} ", dockerfile)
    files = re.findall(r"ADD --checksum=sha256:[0-9a-f]{64} \$\{ENTITY_SOURCE\}/(\S+) ", dockerfile)
    assert sorted(files) == ["LICENSE", "NOTICE", "src/spicyentities/__init__.py", "src/spicyentities/names.py",
                             "src/spicyentities/resolver.py"]
    assert "CREATE VIRTUAL TABLE smoke USING fts5" in dockerfile


def test_dockerfile_copies_all_pyproject_license_files_before_install():
    import tomllib

    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    assert project["license"] == "MIT"
    license_files = project.get("license-files") or []
    assert "LICENSE" in license_files

    dockerfile = DOCKERFILE.read_text(encoding="utf-8")
    builder_stage = dockerfile.split("FROM python:3.12-slim")[1]
    install_idx = builder_stage.index("pip install --no-deps .")
    pre_install = builder_stage[:install_idx]
    copied_tokens: set[str] = set()
    for line in pre_install.splitlines():
        stripped = line.strip()
        if stripped.startswith("COPY "):
            parts = stripped.split()[1:]
            # Exclude flags (--from=...) and the final destination token.
            sources = [p for p in parts[:-1] if not p.startswith("--")]
            copied_tokens.update(sources)
    for rel_path in license_files:
        assert (ROOT / rel_path).is_file(), f"Missing declared license file: {rel_path}"
        assert rel_path in copied_tokens, (
            f"Dockerfile builder stage must COPY {rel_path!r} before `pip install --no-deps .`"
        )


def test_built_wheel_declares_mit_and_includes_license(tmp_path):
    import shutil
    import subprocess
    import zipfile

    uv = shutil.which("uv")
    assert uv is not None, "uv binary required to verify PEP 639 wheel license metadata"
    # Mirror the exact build inputs copied by deploy/cloudflare/Dockerfile before `pip install --no-deps .`.
    ctx = tmp_path / "docker-ctx"
    ctx.mkdir()
    for name in ("pyproject.toml", "README.md", "LICENSE"):
        shutil.copy2(ROOT / name, ctx / name)
    for dirname in ("src", "packaging"):
        shutil.copytree(ROOT / dirname, ctx / dirname)

    out_dir = tmp_path / "dist"
    subprocess.run(
        [uv, "build", "--wheel", "--no-sources", "--out-dir", str(out_dir), str(ctx)],
        check=True,
        capture_output=True,
        text=True,
    )
    wheels = list(out_dir.glob("spicy_regs-*.whl"))
    assert len(wheels) == 1
    with zipfile.ZipFile(wheels[0]) as zf:
        metadata_names = [n for n in zf.namelist() if n.endswith(".dist-info/METADATA")]
        assert len(metadata_names) == 1
        metadata = zf.read(metadata_names[0]).decode("utf-8")
        assert "License-Expression: MIT\n" in metadata
        assert "License-File: LICENSE\n" in metadata
        license_names = [n for n in zf.namelist() if n.endswith(".dist-info/licenses/LICENSE")]
        assert len(license_names) == 1
        packaged = zf.read(license_names[0])
        assert packaged == (ROOT / "LICENSE").read_bytes()
        assert len(packaged) > 500
