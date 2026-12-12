from __future__ import annotations

from pathlib import Path

import jsonschema
import pytest

from knx_nats_bridge.writer_rules import WriterRule, WriterRules, extract_value


def _write(tmp_path: Path, body: str) -> Path:
    p = tmp_path / "writer-rules.yaml"
    p.write_text(body, encoding="utf-8")
    return p


def test_loads_valid_mapping(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "unifi.events.fassade.person"
            ga: "14/3/1"
            dpt: "1.005"
            payload_path: "$.score"
            description: "Person at fassade"
          - subject: "ems-esp.boiler_data"
            ga: "15/2/1"
            dpt: "1.001"
            payload_path: "$.burnstart_active"
        """,
    )
    table = WriterRules.load(path)
    assert len(table) == 2
    assert set(table.subjects()) == {"unifi.events.fassade.person", "ems-esp.boiler_data"}
    [m] = table.for_subject("unifi.events.fassade.person")
    assert m.ga == "14/3/1"
    assert m.dpt == "1.005"
    assert m.payload_path == "$.score"
    assert m.description == "Person at fassade"


def test_loads_deadband_fields(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "solaredge-1.powerflow"
            ga: "15/4/0"
            dpt: "14.056"
            payload_path: "$.grid.power"
            min_delta: 25
            min_delta_pct: 2
          - subject: "warp.evse.state"
            ga: "15/6/0"
            dpt: "5.010"
            payload_path: "$.charger_state"
            min_delta: 0
        """,
    )
    table = WriterRules.load(path)
    [pv] = table.for_subject("solaredge-1.powerflow")
    assert pv.min_delta == 25
    assert pv.min_delta_pct == 2
    [evse] = table.for_subject("warp.evse.state")
    assert evse.min_delta == 0
    assert evse.min_delta_pct is None


def test_deadband_fields_optional(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "unifi.events.fassade.person"
            ga: "14/3/1"
            dpt: "1.005"
            payload_path: "$.knx_value"
        """,
    )
    [m] = WriterRules.load(path).for_subject("unifi.events.fassade.person")
    assert m.min_delta is None
    assert m.min_delta_pct is None


def test_seed_on_start_parsed_and_defaults_false(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "warp.evse.state"
            ga: "15/6/0"
            dpt: "5.010"
            payload_path: "$.error_state"
            seed_on_start: true
          - subject: "warp.evse.state"
            ga: "15/6/2"
            dpt: "5.010"
            payload_path: "$.charger_state"
          - subject: "wallbox.knx.meter"
            ga: "15/6/10"
            dpt: "14.056"
            payload_path: "$.power"
        """,
    )
    table = WriterRules.load(path)
    by_ga = {r.ga: r for r in table}
    assert by_ga["15/6/0"].seed_on_start is True
    assert by_ga["15/6/2"].seed_on_start is False  # default
    assert by_ga["15/6/10"].seed_on_start is False
    # A subject is seedable if ANY of its rules opts in.
    assert table.seed_subjects() == ["warp.evse.state"]


def test_rejects_unknown_rule_key(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "x"
            ga: "1/2/3"
            dpt: "14.056"
            payload_path: "$.power"
            bogus_key: true
        """,
    )
    with pytest.raises(jsonschema.ValidationError):
        WriterRules.load(path)


def test_scale_parsed_and_defaults_none(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "ruuvi.OG.Bad.pressure"
            ga: "8/3/86"
            dpt: "9.006"
            payload_path: "$"
            scale: 100
          - subject: "ruuvi.OG.Bad.temperature"
            ga: "8/3/84"
            dpt: "9.001"
            payload_path: "$"
        """,
    )
    by_ga = {r.ga: r for r in WriterRules.load(path)}
    assert by_ga["8/3/86"].scale == 100
    assert by_ga["8/3/84"].scale is None


@pytest.mark.parametrize("scale", [0, -1])
def test_rejects_scale_not_above_zero(tmp_path: Path, scale: int) -> None:
    path = _write(
        tmp_path,
        f"""
        mappings:
          - subject: "x"
            ga: "1/2/3"
            dpt: "9.006"
            payload_path: "$"
            scale: {scale}
        """,
    )
    with pytest.raises(jsonschema.ValidationError):
        WriterRules.load(path)


def test_value_from_scales_a_number() -> None:
    rule = WriterRule("x", "1/2/3", "9.020", "$.v", scale=1000)
    assert rule.value_from({"v": 2.5}) == 2500


def test_value_from_without_scale_returns_the_field() -> None:
    assert WriterRule("x", "1/2/3", "9.001", "$").value_from(21.5) == 21.5


@pytest.mark.parametrize("value", [True, "on", None])
def test_value_from_rejects_scaling_a_non_number(value: object) -> None:
    rule = WriterRule("x", "1/2/3", "9.006", "$", scale=100)
    with pytest.raises(ValueError, match="scale needs a number"):
        rule.value_from(value)


def test_rejects_negative_min_delta(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "x"
            ga: "1/2/3"
            dpt: "14.056"
            payload_path: "$.power"
            min_delta: -1
        """,
    )
    with pytest.raises(jsonschema.ValidationError):
        WriterRules.load(path)


def test_fan_out_multiple_mappings_per_subject(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "ems-esp.boiler_data"
            ga: "15/2/1"
            dpt: "1.001"
            payload_path: "$.burnstart_active"
          - subject: "ems-esp.boiler_data"
            ga: "15/2/2"
            dpt: "9.001"
            payload_path: "$.curflowtemp"
        """,
    )
    table = WriterRules.load(path)
    assert len(table.for_subject("ems-esp.boiler_data")) == 2


def test_rejects_invalid_ga_format(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "x"
            ga: "14.3.1"
            dpt: "1.001"
            payload_path: "$.foo"
        """,
    )
    with pytest.raises(jsonschema.ValidationError):
        WriterRules.load(path)


def test_rejects_invalid_dpt_format(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "x"
            ga: "1/2/3"
            dpt: "binary"
            payload_path: "$.foo"
        """,
    )
    with pytest.raises(jsonschema.ValidationError):
        WriterRules.load(path)


def test_rejects_unknown_dpt(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "x"
            ga: "1/2/3"
            dpt: "999.999"
            payload_path: "$.foo"
        """,
    )
    with pytest.raises(ValueError, match="unknown DPT"):
        WriterRules.load(path)


def test_rejects_invalid_payload_path(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "x"
            ga: "1/2/3"
            dpt: "1.001"
            payload_path: "score"
        """,
    )
    with pytest.raises(jsonschema.ValidationError):
        WriterRules.load(path)


def test_rejects_unknown_field(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "x"
            ga: "1/2/3"
            dpt: "1.001"
            payload_path: "$.foo"
            transform: "negate"
        """,
    )
    with pytest.raises(jsonschema.ValidationError):
        WriterRules.load(path)


def test_rejects_loop_subject(tmp_path: Path) -> None:
    # Subject under the reader prefix would echo back via the KNX bus.
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "knx.14.3.1"
            ga: "14/3/1"
            dpt: "1.001"
            payload_path: "$.value"
        """,
    )
    with pytest.raises(ValueError, match="reader prefix"):
        WriterRules.load(path, reader_subject_prefix="knx")


def test_rejects_a_rule_on_the_command_subject(tmp_path: Path) -> None:
    # A rule there would write on every command, past the command path's checks.
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "knx.command.3.2.174"
            ga: "3/2/174"
            dpt: "9.001"
            payload_path: "$.value"
        """,
    )
    with pytest.raises(ValueError, match="reader prefix"):
        WriterRules.load(path, reader_subject_prefix="knx")


def test_allows_subject_without_reader_prefix_overlap(tmp_path: Path) -> None:
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "anomaly.foo.warning"
            ga: "15/0/1"
            dpt: "1.001"
            payload_path: "$.firing"
        """,
    )
    table = WriterRules.load(path, reader_subject_prefix="knx")
    assert len(table) == 1


def test_extract_value_root() -> None:
    assert extract_value({"a": 1}, "$") == {"a": 1}


def test_extract_value_nested() -> None:
    assert extract_value({"a": {"b": {"c": 42}}}, "$.a.b.c") == 42


def test_extract_value_missing_key_raises() -> None:
    with pytest.raises(KeyError):
        extract_value({"a": 1}, "$.b")


def test_extract_value_descends_into_scalar_raises() -> None:
    with pytest.raises(KeyError):
        extract_value({"a": 1}, "$.a.b")


# --- directory of rule files -------------------------------------------------


def _write_dir(tmp_path: Path, files: dict[str, str]) -> Path:
    d = tmp_path / "writer-rules.d"
    d.mkdir()
    for name, body in files.items():
        (d / name).write_text(body, encoding="utf-8")
    return d


_RULE_A = """
mappings:
  - subject: "solaredge-1.powerflow"
    ga: "15/4/0"
    dpt: "14.056"
    payload_path: "$.grid.power"
"""

_RULE_B = """
mappings:
  - subject: "ems-esp.boiler_data"
    ga: "15/2/1"
    dpt: "1.001"
    payload_path: "$.burnstart_active"
  - subject: "ems-esp.boiler_data"
    ga: "15/2/2"
    dpt: "9.001"
    payload_path: "$.curflowtemp"
"""


def test_directory_loads_union_in_file_order(tmp_path: Path) -> None:
    # Written out of order on purpose: the loader sorts by file name.
    d = _write_dir(tmp_path, {"20-ems-esp.yaml": _RULE_B, "10-solaredge.yaml": _RULE_A})
    table = WriterRules.load(d, reader_subject_prefix="knx")
    assert len(table) == 3
    assert [r.ga for r in table] == ["15/4/0", "15/2/1", "15/2/2"]
    assert table.subjects() == ["solaredge-1.powerflow", "ems-esp.boiler_data"]


def test_directory_ignores_non_yaml_files(tmp_path: Path) -> None:
    d = _write_dir(
        tmp_path,
        {"10-solaredge.yaml": _RULE_A, "README.md": "# not a rule file\n", "notes.txt": "x"},
    )
    assert len(WriterRules.load(d)) == 1


def test_directory_rejects_ga_claimed_by_two_files(tmp_path: Path) -> None:
    dup = """
mappings:
  - subject: "other.subject"
    ga: "15/4/0"
    dpt: "14.056"
    payload_path: "$.power"
"""
    d = _write_dir(tmp_path, {"10-solaredge.yaml": _RULE_A, "30-other.yaml": dup})
    with pytest.raises(ValueError, match=r"15/4/0") as exc_info:
        WriterRules.load(d)
    message = str(exc_info.value)
    assert "10-solaredge.yaml" in message
    assert "30-other.yaml" in message


def test_directory_rejects_ga_claimed_twice_in_one_file(tmp_path: Path) -> None:
    dup = """
mappings:
  - subject: "a.subject"
    ga: "15/4/0"
    dpt: "14.056"
    payload_path: "$.power"
  - subject: "b.subject"
    ga: "15/4/0"
    dpt: "14.056"
    payload_path: "$.power"
"""
    d = _write_dir(tmp_path, {"10-one.yaml": dup})
    with pytest.raises(ValueError, match=r"15/4/0.*10-one\.yaml"):
        WriterRules.load(d)


def test_single_file_rejects_duplicate_ga(tmp_path: Path) -> None:
    # One GA, one writer — the check holds for the single-file form too.
    path = _write(
        tmp_path,
        """
        mappings:
          - subject: "a.subject"
            ga: "15/4/0"
            dpt: "14.056"
            payload_path: "$.power"
          - subject: "b.subject"
            ga: "15/4/0"
            dpt: "14.056"
            payload_path: "$.power"
        """,
    )
    with pytest.raises(ValueError, match=r"15/4/0.*writer-rules\.yaml"):
        WriterRules.load(path)


def test_directory_schema_error_names_the_file(tmp_path: Path) -> None:
    bad = """
mappings:
  - subject: "x"
    ga: "1/2/3"
    dpt: "14.056"
    payload_path: "$.power"
    bogus_key: true
"""
    d = _write_dir(tmp_path, {"10-solaredge.yaml": _RULE_A, "20-bad.yaml": bad})
    with pytest.raises(jsonschema.ValidationError, match=r"20-bad\.yaml"):
        WriterRules.load(d)


def test_directory_dpt_error_names_the_file(tmp_path: Path) -> None:
    bad = """
mappings:
  - subject: "x"
    ga: "1/2/3"
    dpt: "999.999"
    payload_path: "$.power"
"""
    d = _write_dir(tmp_path, {"10-solaredge.yaml": _RULE_A, "20-bad.yaml": bad})
    with pytest.raises(ValueError, match=r"20-bad\.yaml.*unknown DPT"):
        WriterRules.load(d)


def test_directory_loop_subject_names_the_file(tmp_path: Path) -> None:
    bad = """
mappings:
  - subject: "knx.14.3.1"
    ga: "14/3/1"
    dpt: "1.001"
    payload_path: "$.value"
"""
    d = _write_dir(tmp_path, {"10-solaredge.yaml": _RULE_A, "20-bad.yaml": bad})
    with pytest.raises(ValueError, match=r"20-bad\.yaml.*reader prefix"):
        WriterRules.load(d, reader_subject_prefix="knx")


def test_empty_directory_raises_like_missing_file(tmp_path: Path) -> None:
    d = _write_dir(tmp_path, {})
    with pytest.raises(FileNotFoundError, match=r"writer-rules\.d"):
        WriterRules.load(d)


def test_directory_without_yaml_raises_like_missing_file(tmp_path: Path) -> None:
    d = _write_dir(tmp_path, {"README.md": "# nothing here\n"})
    with pytest.raises(FileNotFoundError, match=r"writer-rules\.d"):
        WriterRules.load(d)


def test_missing_path_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        WriterRules.load(tmp_path / "does-not-exist.yaml")
