"""Acceptance: the row oracle compares nested struct, list and map values (RL-B-007).

Before this change ``services/attest._multiset`` hashed each value, so any struct,
list or map read back through ``to_json`` (a dict or list) raised ``TypeError`` and no
nested value could be compared. Each test pins one correctness property, with a
negative control: a deliberately wrong nested value must FAIL, never match.
"""

from __future__ import annotations

import copy

import pytest

from iceberg_compat.services.attest import canonical_value, compare_rows

ROW = {
    "id": 21,
    "s": {"a": 1, "b": "x"},
    "arr": [{"a": 1, "b": "p"}, {"a": 2, "b": None}],
    "m": {"k1": {"a": 10, "b": "v1"}, "k2": {"a": 20, "b": None}},
}


def _match(expected, actual) -> bool:
    return compare_rows(expected, actual)["match"]


class TestNestedValuesCompare:
    def test_identical_nested_rows_match(self):
        assert _match([ROW], [copy.deepcopy(ROW)])

    def test_no_type_error_on_unhashable_values(self):
        # The pre-fix failure mode: dict/list values were hashed directly.
        result = compare_rows([ROW], [copy.deepcopy(ROW)])
        assert result["match"] is True and result["missing"] == []

    @pytest.mark.parametrize("path, value", [
        (("s", "a"), 2),                      # struct field value
        (("arr", 1, "a"), 3),                 # list element's struct field
        (("m", "k1", "b"), "other"),          # map value's struct field
    ])
    def test_a_wrong_nested_value_is_caught(self, path, value):
        actual = copy.deepcopy(ROW)
        target = actual
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = value
        result = compare_rows([ROW], [actual])
        assert result["match"] is False
        # Reported rows keep their nested values (not hashed keys).
        assert result["missing"] == [ROW] and result["unexpected"] == [actual]

    def test_list_order_matters(self):
        actual = copy.deepcopy(ROW)
        actual["arr"].reverse()
        assert not _match([ROW], [actual])

    def test_list_duplicates_count(self):
        actual = copy.deepcopy(ROW)
        actual["arr"].append(copy.deepcopy(actual["arr"][0]))
        assert not _match([ROW], [actual])

    def test_map_key_order_does_not_matter(self):
        actual = copy.deepcopy(ROW)
        actual["m"] = dict(reversed(list(actual["m"].items())))
        assert _match([ROW], [actual])

    def test_struct_field_order_does_not_matter(self):
        actual = copy.deepcopy(ROW)
        actual["s"] = {"b": "x", "a": 1}
        assert _match([ROW], [actual])

    def test_missing_map_key_is_caught(self):
        actual = copy.deepcopy(ROW)
        del actual["m"]["k2"]
        assert not _match([ROW], [actual])


class TestNullEmptyMissingAreDistinct:
    """TYPE.nested_null's assertion: 'Null vs empty vs missing fields distinct'."""

    @pytest.mark.parametrize("left, right", [
        (None, []),          # null list vs empty list
        (None, {}),          # null map/struct vs empty
        ([], {}),            # empty list vs empty map
        ({"a": None}, {}),   # struct field null vs absent
        ([None], []),        # list with a null element vs empty list
        ({"k": None}, {"k": {}}),  # null map value vs empty struct value
    ])
    def test_distinct(self, left, right):
        assert canonical_value(left) != canonical_value(right)
        assert not _match([{"id": 1, "c": left}], [{"id": 1, "c": right}])

    def test_nested_missing_key_is_not_a_null_value(self):
        expected = [{"id": 1, "s": {"a": None, "b": "x"}}]
        actual = [{"id": 1, "s": {"b": "x"}}]
        assert not _match(expected, actual)


class TestTypesAreNotConflated:
    def test_bool_is_not_an_integer(self):
        # Python's True == 1 previously made these one multiset key.
        assert not _match([{"id": 1, "b": True}], [{"id": 1, "b": 1}])

    def test_string_is_not_a_number(self):
        assert not _match([{"id": 1, "v": "1"}], [{"id": 1, "v": 1}])
        assert not _match([{"id": 1, "s": {"a": "1"}}], [{"id": 1, "s": {"a": 1}}])

    def test_json_numbers_compare_by_value(self):
        # JSON keeps no int/float distinction (a DECIMAL 10.00 reads back as 10.0).
        assert _match([{"id": 1, "d": 10}], [{"id": 1, "d": 10.0}])

    def test_nan_equals_nan(self):
        assert _match([{"id": 1, "f": float("nan")}], [{"id": 1, "f": float("nan")}])


class TestTopLevelBehaviourUnchanged:
    """The flat-row properties the Phase 3 tests pin still hold."""

    def test_duplicates_count(self):
        rows = [{"id": 1, "s": {"a": 1}}]
        assert not _match(rows, rows + rows)

    def test_top_level_missing_column_is_not_null(self):
        assert not _match([{"id": 2, "note": None}], [{"id": 2}])
