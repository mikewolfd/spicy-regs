"""The pinned reader wheel is the one its receipt records, and its raw archive keeps exact originals."""

import gzip
import hashlib
import json
import re
import tomllib
import zipfile
from email.parser import BytesParser
from pathlib import Path

import pytest
from spicy_docs.storage.publication import ImmutablePublicationError
from spicy_docs.storage.raw_archive import CentralRawArchiveStore


def _assert_receipt_is_for(wheel: Path, package: str, version: str) -> None:
    """The receipt names this package, these exact wheel bytes and every packaged source file, and nothing else."""
    receipt = json.loads(wheel.with_name(f"{package.replace('-', '_')}-{version}.json").read_text())
    assert (receipt["package"], receipt["filename"], receipt["version"]) == (package, wheel.name, version)
    assert receipt["byte_size"] == wheel.stat().st_size
    assert receipt["sha256"] == hashlib.sha256(wheel.read_bytes()).hexdigest()
    with zipfile.ZipFile(wheel) as archive:
        packaged = {
            name: hashlib.sha256(archive.read(name)).hexdigest()
            for name in archive.namelist()
            if ".dist-info/" not in name and not name.endswith("/")
        }
    assert packaged == receipt["source_package_files"]


def test_pinned_reader_wheel_matches_its_receipt():
    """`uv sync --frozen` already holds the wheel to the lock's hash; this holds the receipt to the wheel."""
    root = Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text())
    wheel = root / project["tool"]["uv"]["sources"]["spicy-docs"]["path"]
    version = wheel.name.removeprefix("spicy_docs-").removesuffix("-py3-none-any.whl")
    # The reviewed Word build joins the existing reader and House feed build families.
    pattern = r"\d+\.\d+\.\d+(?:\+(?:readers\.\d{8}\.\d+(?:\.housefeed\.\d+)?|word\.\d{8}\.\d+))?"
    assert re.fullmatch(pattern, version), version
    _assert_receipt_is_for(wheel, "spicy-docs", version)
    with zipfile.ZipFile(wheel) as archive:
        assert {"spicy_docs/storage/raw_archive.py", "spicy_docs/reading/refusals.py"} <= set(archive.namelist())
        metadata = BytesParser().parsebytes(archive.read(f"spicy_docs-{version}.dist-info/METADATA"))
        assert metadata["Name"] == "spicy-docs" and metadata["Version"] == version


def test_pinned_persons_wheel_matches_its_receipt():
    root = Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text())
    wheel = root / project["tool"]["uv"]["sources"]["spicy-docs-persons"]["path"]
    version = wheel.name.removeprefix("spicy_docs_persons-").removesuffix("-py3-none-any.whl")
    _assert_receipt_is_for(wheel, "spicy-docs-persons", version)


def test_pinned_rulespec_wheel_matches_its_receipt_and_reader_dependency():
    root = Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text())
    sources = project["tool"]["uv"]["sources"]
    wheel = root / sources["rulespec-artifacts"]["path"]
    version = wheel.name.removeprefix("rulespec_artifacts-").removesuffix("-py3-none-any.whl")
    receipt = json.loads((root / f"vendor/rulespec_artifacts-{version}.json").read_text())
    assert (receipt["filename"], receipt["version"]) == (wheel.name, version)
    assert (receipt["byte_size"], receipt["sha256"]) == (wheel.stat().st_size, hashlib.sha256(wheel.read_bytes()).hexdigest())
    with zipfile.ZipFile(root / sources["spicy-docs"]["path"]) as docs:
        metadata = BytesParser().parsebytes(docs.read(next(n for n in docs.namelist() if n.endswith(".dist-info/METADATA"))))
    requires = metadata.get_all("Requires-Dist") or []
    [requirement] = [r for r in requires if r.startswith("rulespec-artifacts==")]
    required = requirement.split("==")[1]
    if required != version:
        # Allow an explicit project override advancing the patch release within the same minor series
        # (for example, replacing pre-license 1.1.3 with license-clean 1.1.4 while spicy-docs stays held).
        assert required.rpartition(".")[0] == version.rpartition(".")[0]
        assert int(required.rpartition(".")[2]) < int(version.rpartition(".")[2])
        assert f"rulespec-artifacts=={version}" in project["tool"]["uv"]["override-dependencies"]


def test_vendored_public_wheels_carry_clean_licenses_without_placeholders():
    root = Path(__file__).parents[1]
    expected = {
        "rulespec_artifacts-": ("Apache-2.0 AND CC-BY-4.0", ("LICENSE", "LICENSE-CODE", "LICENSE-SPEC", "NOTICE")),
        "data_design_kit-": ("Apache-2.0", ("LICENSE", "NOTICE")),
        "refspec-": ("Apache-2.0 AND MIT", ("LICENSE", "NOTICE")),
    }
    for prefix, (expr, files) in expected.items():
        matches = sorted((root / "vendor").glob(f"{prefix}*.whl"))
        assert len(matches) == 1, f"Expected 1 wheel matching {prefix}*, found {matches}"
        with zipfile.ZipFile(matches[0]) as zf:
            meta_name = next(n for n in zf.namelist() if n.endswith(".dist-info/METADATA"))
            meta = zf.read(meta_name).decode("utf-8")
            assert "PLACEHOLDER" not in meta
            assert "in confidence" not in meta.lower()
            assert f"License-Expression: {expr}\n" in meta
            for fname in files:
                entries = [n for n in zf.namelist() if n.endswith(f".dist-info/licenses/{fname}")]
                assert len(entries) == 1, f"{matches[0].name} missing {fname}"
                body = zf.read(entries[0]).decode("utf-8")
                assert len(body.strip()) > 100
                assert "PLACEHOLDER" not in body
                assert "in confidence" not in body.lower()


def test_pinned_citations_wheel_is_zero_dep_and_matches_reader_dependency():
    root = Path(__file__).parents[1]
    project = tomllib.loads((root / "pyproject.toml").read_text())
    sources = project["tool"]["uv"]["sources"]
    cit_wheel = root / sources["spicy-docs-citations"]["path"]
    cit_version = cit_wheel.name.removeprefix("spicy_docs_citations-").removesuffix("-py3-none-any.whl")
    assert re.fullmatch(r"1\.2\.3(?:\+ss\.kew8\.\d{8}\.\d+)?", cit_version), cit_version
    if "+" in cit_version:
        _assert_receipt_is_for(cit_wheel, "spicy-docs-citations", cit_version)
    with zipfile.ZipFile(cit_wheel) as archive:
        cit_meta = BytesParser().parsebytes(
            archive.read(f"spicy_docs_citations-{cit_version}.dist-info/METADATA")
        )
        assert cit_meta["Name"] == "spicy-docs-citations" and cit_meta["Version"] == cit_version
        assert (cit_meta.get_all("Requires-Dist") or []) == []
        assert "spicy_docs_citations/engine_evidence.py" in set(archive.namelist())
    with zipfile.ZipFile(root / sources["spicy-docs"]["path"]) as docs:
        docs_meta = BytesParser().parsebytes(
            docs.read(next(n for n in docs.namelist() if n.endswith(".dist-info/METADATA")))
        )
    base_version = cit_version.partition("+")[0]
    requires = docs_meta.get_all("Requires-Dist") or []
    [requirement] = [r for r in requires if r.startswith("spicy-docs-citations==")]
    required = requirement.split("==")[1]
    if required not in {cit_version, base_version}:
        # The reader pins the first qualified build. A replacement must be an
        # explicit project override within that same candidate series.
        assert required.rpartition(".")[0] == cit_version.rpartition(".")[0]
        assert required.rpartition(".")[2].isdigit()
        assert int(required.rpartition(".")[2]) < int(cit_version.rpartition(".")[2])
        assert f"spicy-docs-citations=={cit_version}" in project["tool"]["uv"]["override-dependencies"]


def test_pinned_readers_accept_the_first_sources_of_2027():
    """The wheels before these ended the House's default years at 2026 and dropped the Register, bill and report cites."""
    from spicy_docs.sources.house_disclosures import index_years
    from spicy_docs_citations import BULK_CITATION_KINDS, extract_document_citation_evidence

    body = (
        "See 92 FR 1234 (Jan. 8, 2027), 141 Stat. 12, Pub. L. 120-1, H.R. 1 of the 120th Congress, "
        "H. Rept. 120-5 and Executive Order 14700."
    )
    assert extract_document_citation_evidence({"body": body}, kinds=BULK_CITATION_KINDS).cited_references == (
        "bill_number:120-hr-1",
        "committee_report:120-hrpt-5",
        "executive_order:14700",
        "federal_register_cite:92-1234",
        "public_law:120-public-1",
        "statutes_at_large:141-12",
    )
    assert 2027 in index_years()


@pytest.mark.parametrize("existing", [None, "raw", "gzip"])
def test_stream_capture_reuses_exact_original_without_duplicate_wrapper(tmp_path, existing):
    body = b"publisher bytes\r\n\x00" * 20
    digest = hashlib.sha256(body).hexdigest()
    store = CentralRawArchiveStore(tmp_path)
    original = tmp_path / "objects/sha256" / digest[:2] / digest
    if existing is not None:
        original = original.with_suffix(".gz") if existing == "gzip" else original
        original.parent.mkdir(parents=True)
        original.write_bytes(gzip.compress(body, mtime=0) if existing == "gzip" else body)
    result = store.put_stream(iter([body[:20], body[20:]]), max_bytes=len(body))
    assert result.blob_ref == "sha256:" + digest
    assert result.byte_size == len(body) and result.reused == (existing is not None)
    assert [path for path in (tmp_path / "objects").rglob("*") if path.is_file()] == [original]
    with store.open(result.blob_ref) as stream:
        assert stream.read() == body


@pytest.mark.parametrize("failure", ["overflow", "interrupted"])
def test_stream_failure_publishes_no_partial_original(tmp_path, failure):
    store = CentralRawArchiveStore(tmp_path)

    def chunks():
        yield b"first"
        if failure == "interrupted":
            raise OSError("source interrupted")
        yield b"beyond limit"

    error = OSError if failure == "interrupted" else ImmutablePublicationError
    with pytest.raises(error):
        store.put_stream(chunks(), max_bytes=5)
    assert not [path for path in tmp_path.rglob("*") if path.is_file()]
