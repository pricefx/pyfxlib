# Copyright 2025-2026 Pricefx
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from collections.abc import Iterator, Set
import copy
from datetime import date
import logging
from typing import Any, get_args, Literal

from pydantic import BaseModel
import pytest

from tests.unit.backend_versions import supported_by_every_backend_from

from pyfxlib.lowlevel.querycompat import (
    _feature_usages,
    _field_usage,
    _MODEL_KIND_USAGES,
    _REQUIREMENTS,
    _TABLE_KIND_RENAMES,
    _usages,
    adapt_query_to_backend,
    adapt_table_to_backend,
    Feature,
    QueryCompatibility,
    QueryCompatibilityProvider,
    Requirement,
    UnsupportedQueryError,
    Usage,
    UsageCategory,
)
from pyfxlib.schema import (
    AddColumns,
    AdvancedCriteria,
    BackendVersion,
    CompanyParameterRows,
    Frame,
    FrameExclusion,
    FrameType,
    HistoricalConditionRecords,
    JoinPipeline,
    JoinTable,
    LiteralValue,
    LiteralValueType,
    MIN_DEPRECATED_BACKEND_VERSION,
    Notification,
    Operation,
    OperationAgg,
    PADataFeed,
    PADatamart,
    PADataSource,
    PfxCamelCaseModel,
    Pipeline,
    PreviousStageSelectable,
    PreviousStageWindowFunction,
    PreviousStageWindowFunctionCall,
    Products,
    QueryTable,
    RankOverOperation,
    SelectColumns,
    Source,
    SourceColumnReference,
    SourceFunction,
    SourceSelectable,
    Table,
    TableGroup,
    UnboundedFollowing,
    UnboundedPreceding,
    Users,
    VersionBounds,
    WindowOperation,
)
import pyfxlib.schema.query as query_schema


class _Backend:
    """Compatibility provider of a backend at `version`, counting how many times it is asked."""

    def __init__(self, version: str) -> None:
        self.compatibility = QueryCompatibility.for_backend(BackendVersion.parse(version))
        self.calls = 0

    async def __call__(self) -> QueryCompatibility:
        self.calls += 1
        return self.compatibility


async def _never_asked() -> QueryCompatibility:
    raise AssertionError("the backend compatibility must not be asked for")


def _query(*tables: dict[str, Any]) -> dict[str, Any]:
    """A pipeline sourcing the first table, and joining each next one as a nested pipeline."""
    first, *joined = tables
    return {
        "kind": "pipeline",
        "stages": [
            {"kind": "source", "table": first},
            *(
                {
                    "kind": "join",
                    "type": "INNER",
                    "pipeline": {"kind": "pipeline", "stages": [{"kind": "source", "table": t}]},
                    "criteria": {"kind": "literal", "type": "BOOLEAN", "value": True},
                }
                for t in joined
            ),
        ],
    }


def _kinds(query: dict[str, Any]) -> list[str]:
    stages = query["stages"]
    return [stages[0]["table"]["kind"]] + [
        stage["pipeline"]["stages"][0]["table"]["kind"] for stage in stages[1:]
    ]


def _feed(kind: str) -> dict[str, Any]:
    return {"kind": kind, "dataFeedUniqueName": "DF"}


def _source(kind: str) -> dict[str, Any]:
    return {"kind": kind, "dataSourceUniqueName": "DS"}


# Backends on either side of PFUN-35498, which landed in 16.3.11 and 17.0.2.
_OLD_BACKENDS = ["15.2.0", "16.3.10", "17.0.1"]
_NEW_BACKENDS = ["16.3.11", "17.0.2", "18.0.0"]


@pytest.mark.asyncio
@pytest.mark.parametrize("version", _OLD_BACKENDS)
@pytest.mark.parametrize("kind", ["dataFeed", "datafeed"])
async def test_data_feed_is_sent_as_datafeed_to_old_backends(version: str, kind: str) -> None:
    adapted = await adapt_query_to_backend(_query(_feed(kind)), _Backend(version))

    assert _kinds(adapted) == ["datafeed"]


@pytest.mark.asyncio
@pytest.mark.parametrize("version", _NEW_BACKENDS)
@pytest.mark.parametrize("kind", ["dataFeed", "datafeed"])
async def test_data_feed_is_sent_as_data_feed_to_new_backends(version: str, kind: str) -> None:
    adapted = await adapt_query_to_backend(_query(_feed(kind)), _Backend(version))

    assert _kinds(adapted) == ["dataFeed"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "version,kind,expected",
    [
        *((version, "dataSource", "datasource") for version in _OLD_BACKENDS),
        *((version, "datasource", "datasource") for version in _OLD_BACKENDS),
        *((version, "dataSource", "dataSource") for version in _NEW_BACKENDS),
        # Deprecated but still accepted: sent as is, and logged.
        *((version, "datasource", "datasource") for version in _NEW_BACKENDS),
    ],
)
async def test_data_source_is_sent_as_a_kind_the_backend_knows(
    version: str, kind: str, expected: str
) -> None:
    adapted = await adapt_query_to_backend(_query(_source(kind)), _Backend(version))

    assert _kinds(adapted) == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "version,kind,message",
    [
        ("17.0.1", "dataFeed", "'dataFeed' rewritten to 'datafeed'"),
        ("17.0.2", "datafeed", "'datafeed' rewritten to 'dataFeed'"),
        ("16.3.10", "dataSource", "'dataSource' rewritten to 'datasource'"),
        ("16.3.11", "datasource", "'datasource' is deprecated"),
    ],
)
async def test_each_rewrite_and_deprecated_kind_logs_one_debug_message(
    version: str, kind: str, message: str, caplog: pytest.LogCaptureFixture
) -> None:
    table = _feed(kind) if kind.lower() == "datafeed" else _source(kind)

    with caplog.at_level(logging.DEBUG, logger="pyfxlib.lowlevel.querycompat"):
        await adapt_query_to_backend(_query(table), _Backend(version))

    assert [record.levelno for record in caplog.records] == [logging.DEBUG]
    assert message in caplog.records[0].getMessage()
    assert version in caplog.records[0].getMessage()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "version,table", [("17.0.2", _feed("dataFeed")), ("16.3.10", _source("datasource"))]
)
async def test_a_kind_the_backend_knows_logs_nothing(
    version: str, table: dict[str, Any], caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.DEBUG, logger="pyfxlib.lowlevel.querycompat"):
        await adapt_query_to_backend(_query(table), _Backend(version))

    assert caplog.records == []


@pytest.mark.asyncio
async def test_tables_of_joined_pipelines_are_adapted_too() -> None:
    query = _query({"kind": "products"}, _feed("dataFeed"), _source("dataSource"))

    adapted = await adapt_query_to_backend(query, _Backend("16.3.10"))

    assert _kinds(adapted) == ["products", "datafeed", "datasource"]


@pytest.mark.asyncio
async def test_the_caller_query_is_never_modified() -> None:
    query = _query(_feed("dataFeed"), _source("dataSource"))
    original = copy.deepcopy(query)

    adapted = await adapt_query_to_backend(query, _Backend("16.3.10"))

    assert query == original
    assert adapted != query


@pytest.mark.asyncio
async def test_the_compatibility_is_asked_for_once_per_query() -> None:
    backend = _Backend("16.3.10")

    await adapt_query_to_backend(_query(_feed("dataFeed"), _source("datasource")), backend)

    assert backend.calls == 1


@pytest.mark.asyncio
async def test_the_compatibility_is_not_asked_for_a_15_0_0_query() -> None:
    """Nothing renamed and nothing past the 15.0.0 baseline: no need to know the backend."""
    never: QueryCompatibilityProvider = _never_asked
    query = {
        "kind": "pipeline",
        "stages": [
            {"kind": "source", "table": {"kind": "products"}},
            {
                "kind": "join",
                "type": "LEFT_OUTER",
                "table": {"kind": "datamart", "datamartUniqueName": "DM"},
                "criteria": {"kind": "literal", "type": "BOOLEAN", "value": True},
            },
            {"kind": "take", "count": 10},
        ],
    }

    assert await adapt_query_to_backend(query, never) == query


# The first release of the Query API: older backends pyfxlib handles have no endpoint.
_QUERY_API_RELEASE = BackendVersion(major=15, minor=0, patch=0)


def _oldest_handled_query_backend() -> BackendVersion:
    """The oldest backend with the Query API pyfxlib keeps the code for, deprecated or not."""
    return max(MIN_DEPRECATED_BACKEND_VERSION, _QUERY_API_RELEASE)


def test_no_requirement_is_met_by_every_handled_backend() -> None:
    """Fails once the minimum backend rises past a requirement: see CONTRIBUTING.md."""
    oldest = _oldest_handled_query_backend()
    met = [
        usage
        for usage, requirement in _REQUIREMENTS.items()
        if supported_by_every_backend_from(oldest, requirement.since)
    ]

    assert met == [], (
        f"Every backend from {oldest} meets these: drop them from"
        " `querycompat._REQUIREMENTS`, and add them to the baselines of these tests."
    )


def test_no_table_kind_rename_is_known_by_every_handled_backend() -> None:
    """Fails once the minimum backend rises past a rename: see CONTRIBUTING.md."""
    oldest = _oldest_handled_query_backend()
    known = [
        rename.new
        for rename in _TABLE_KIND_RENAMES
        if supported_by_every_backend_from(oldest, rename.since)
    ]

    assert known == [], (
        f"Every backend from {oldest} knows these: drop their rename"
        " from `querycompat._TABLE_KIND_RENAMES`, and their old spelling from the schema."
    )


# The QueryApiDTO version history, written out independently of `_REQUIREMENTS`: for each
# table, releases that have it, and releases just before it on each backport line.
_TABLE_HISTORY: list[tuple[str, list[str], list[str]]] = [
    *(
        (table, ["15.0.3", "15.1.0", "16.0.0"], ["15.0.2"])
        for table in (
            "customers",
            "sellers",
            "customerExtensionRows",
            "sellerExtensionRows",
            "conditionRecords",
            "quoteLineItems",
            "rebateLineItems",
            "contractLineItems",
            "compensationLineItems",
            "calculationGrids",
            "calculationGridLineItems",
            "priceLists",
            "priceListLineItems",
            "priceGrids",
            "priceGridLineItems",
            "rebateRecords",
            "compensationRecords",
            "modelTable",
            "rollup",
        )
    ),
    ("actionItems", ["15.0.6", "15.1.0"], ["15.0.5"]),
    ("productCompetitions", ["15.3.8", "16.0.0"], ["15.3.7"]),
    *(
        (table, ["15.3.15", "16.1.1", "16.2.0"], ["15.3.14", "16.1.0"])
        for table in (
            "productBillOfMaterials",
            "companyParameterTables",
            "claimLineItems",
            "customForms",
            "jobStatusTrackers",
        )
    ),
    ("productReferences", ["15.3.16", "16.2.1", "16.3.0"], ["15.3.15", "16.2.0"]),
    ("claims", ["15.3.17", "16.2.2", "16.3.0"], ["15.3.16", "16.2.1"]),
    (
        "historicalConditionRecords",
        ["16.3.12", "17.0.3", "17.1.0"],
        ["16.3.11", "17.0.2", "15.3.30"],
    ),
    ("users", ["16.3.16", "17.0.7", "17.1.0"], ["16.3.15", "17.0.6", "15.3.30"]),
]


def _table(kind: str) -> dict[str, Any]:
    return {"kind": kind}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind,version",
    [(kind, version) for kind, supported, _ in _TABLE_HISTORY for version in supported],
)
async def test_a_table_is_accepted_from_the_release_that_brought_it(
    kind: str, version: str
) -> None:
    query = _query(_table(kind))

    assert await adapt_query_to_backend(query, _Backend(version)) == query


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind,version",
    [(kind, version) for kind, _, unsupported in _TABLE_HISTORY for version in unsupported],
)
async def test_a_table_is_rejected_by_backends_predating_it(kind: str, version: str) -> None:
    with pytest.raises(UnsupportedQueryError, match=f"table '{kind}'") as raised:
        await adapt_query_to_backend(_query(_table(kind)), _Backend(version))

    assert raised.value.version == BackendVersion.parse(version)
    assert list(raised.value.unsupported) == [Usage(UsageCategory.TABLE, kind)]


@pytest.mark.asyncio
async def test_every_unsupported_table_is_reported_at_once_joined_pipelines_included() -> None:
    query = _query(_table("products"), _table("users"), _table("historicalConditionRecords"))

    with pytest.raises(UnsupportedQueryError) as raised:
        await adapt_query_to_backend(query, _Backend("16.3.11"))

    assert set(raised.value.unsupported) == {
        Usage(UsageCategory.TABLE, "users"),
        Usage(UsageCategory.TABLE, "historicalConditionRecords"),
    }
    message = str(raised.value)
    assert "backend 16.3.11" in message
    assert "table 'users', supported from 16.3.16 or 17.0.7 (PFUN-27391)" in message
    assert "table 'historicalConditionRecords', supported from 16.3.12 or 17.0.3" in message


@pytest.mark.asyncio
@pytest.mark.parametrize("version,kind", [("17.0.1", "datafeed"), ("17.0.2", "dataFeed")])
async def test_a_table_on_its_own_is_sent_as_a_kind_the_backend_knows(
    version: str, kind: str
) -> None:
    table = _feed("dataFeed")

    adapted = await adapt_table_to_backend(table, _Backend(version))

    assert adapted == _feed(kind)
    assert table == _feed("dataFeed")


@pytest.mark.asyncio
async def test_a_table_on_its_own_is_rejected_by_backends_predating_it() -> None:
    with pytest.raises(UnsupportedQueryError) as raised:
        await adapt_table_to_backend(_table("users"), _Backend("17.0.6"))

    assert list(raised.value.unsupported) == [Usage(UsageCategory.TABLE, "users")]


@pytest.mark.asyncio
async def test_a_table_field_on_its_own_is_rejected_by_backends_predating_it() -> None:
    table = {
        "kind": "companyParameterRows",
        "companyParameterUniqueName": "CP",
        "targetDate": "2026-01-31",
    }

    with pytest.raises(UnsupportedQueryError) as raised:
        await adapt_table_to_backend(table, _Backend("16.3.5"))

    assert list(raised.value.unsupported) == [
        Usage(UsageCategory.FIELD, "companyParameterRows.targetDate")
    ]


def _at(version: str) -> QueryCompatibility:
    return QueryCompatibility.for_backend(BackendVersion.parse(version))


@pytest.mark.parametrize(
    "version,feature,supported",
    [
        ("15.0.0", Products, True),
        ("17.0.6", Users, False),
        ("17.0.7", Users, True),
        ("16.3.11", HistoricalConditionRecords, False),
        ("16.3.12", HistoricalConditionRecords, True),
        ("17.0.2", HistoricalConditionRecords, False),
        ("17.0.3", HistoricalConditionRecords, True),
        # Renamed kinds are rewritten for any backend.
        ("15.0.0", PADataFeed, True),
        ("15.0.0", PADataSource, True),
        ("15.0.9", SelectColumns, False),
        ("15.1.0", SelectColumns, True),
        # A join on a pipeline sends `join.pipeline`, a required field.
        ("16.3.9", JoinPipeline, False),
        ("16.3.9", JoinTable, True),
        ("16.3.10", JoinPipeline, True),
        ("15.0.4", PreviousStageWindowFunction, False),
        ("15.0.5", PreviousStageWindowFunction, True),
        ("16.3.5", Operation.SAFE_DIV, False),
        ("17.2.0", Operation.SAFE_DIV, True),
        ("16.3.5", RankOverOperation.PERCENT_RANK_OVER, False),
        ("16.2.2", Operation.GREATEST, False),
        ("16.2.3", Operation.GREATEST, True),
        ("15.0.0", OperationAgg.SUM, True),
        ("16.3.6", LiteralValueType.DURATION, False),
        ("16.3.7", LiteralValueType.DURATION, True),
        # The function a window function applies needs window functions.
        ("15.0.4", WindowOperation.ROW_NUMBER, False),
        ("15.0.5", WindowOperation.ROW_NUMBER, True),
        ("15.0.4", PreviousStageWindowFunctionCall, False),
        ("15.0.5", PreviousStageWindowFunctionCall, True),
    ],
)
def test_supports_follows_the_requirements_of_the_feature(
    version: str, feature: Feature, supported: bool
) -> None:
    assert _at(version).supports(feature) is supported


_16_3_5 = _at("16.3.5")


def _schema_features() -> Iterator[tuple[Feature, tuple[str, ...]]]:
    """Every feature of the schema, each model with all of its optional fields named."""
    for enum in (Operation, OperationAgg, RankOverOperation, WindowOperation, LiteralValueType):
        for member in enum:
            yield member, ()
    for model in _MODEL_KIND_USAGES:
        yield model, tuple(name for name in model.model_fields if name != "kind")


def test_every_requirement_can_be_asked_about() -> None:
    """A requirement misspelled in `_REQUIREMENTS`, or out of reach of `supports`, fails here."""
    reachable = {
        usage
        for feature, fields in _schema_features()
        for usage in _feature_usages(feature, fields)
    }

    assert not set(_REQUIREMENTS) - reachable


def test_supports_counts_optional_fields_only_when_named() -> None:
    assert _16_3_5.supports(CompanyParameterRows)
    assert not _16_3_5.supports(CompanyParameterRows, "target_date")
    assert _at("16.3.6").supports(CompanyParameterRows, "target_date")


@pytest.mark.parametrize("field", ["targetDate", "kind", "nope"])
def test_supports_rejects_what_is_not_a_field_of_the_model(field: str) -> None:
    with pytest.raises(ValueError, match="CompanyParameterRows has no field"):
        _16_3_5.supports(CompanyParameterRows, field)


def test_supports_counts_the_optional_fields_always_sent() -> None:
    """A field whose default is not None is sent anyway, so `check` would see it too."""
    usage = Usage(UsageCategory.FIELD, "source.columns")
    compatibility = QueryCompatibility(
        _16_3_5.version, {usage: Requirement(VersionBounds("99.0.0"), "PFUN-0")}
    )

    assert not compatibility.supports(Source)
    assert usage in set(_usages(Source(table=Products()).model_dump(mode="json")))


@pytest.mark.parametrize("model", [Frame, AdvancedCriteria, Notification])
def test_supports_rejects_what_is_no_query_model(model: type[PfxCamelCaseModel]) -> None:
    """Out of the `Feature` type, so only reachable by a caller not type checked."""
    with pytest.raises(TypeError, match="is not a Query API model"):
        _16_3_5.supports(model)  # type: ignore[arg-type]


def test_supports_rejects_a_table_no_query_accepts() -> None:
    """A table model out of `Table`, `QueryTable` itself included, cannot be sent in a query."""

    class NewTable(QueryTable):
        group = TableGroup.PB

        kind: Literal["newTable"] = "newTable"

    for model in (QueryTable, NewTable):
        with pytest.raises(TypeError, match="queries only accept the tables of `Table`"):
            _16_3_5.supports(model)  # type: ignore[arg-type]


def test_supports_rejects_a_subclass_of_a_query_model() -> None:
    """Query models are final, so only reachable by a caller not type checked."""

    class MyDatamart(PADatamart):  # type: ignore[misc]
        pass

    with pytest.raises(TypeError, match="subclasses the Query API model PADatamart"):
        _16_3_5.supports(MyDatamart)


@pytest.mark.parametrize("feature", ["safeDiv", Operation.SAFE_DIV.value, 42, None])
def test_supports_rejects_what_is_no_feature(feature: Any) -> None:
    """Out of the `Feature` type, so only reachable by a caller not type checked."""
    with pytest.raises(TypeError, match="is not a Feature"):
        _16_3_5.supports(feature)


def test_supports_rejects_fields_of_what_is_not_a_model() -> None:
    with pytest.raises(TypeError, match="Only a model takes fields"):
        _16_3_5.supports(Operation.SAFE_DIV, "name")


def _pipeline() -> Pipeline:
    """A pipeline on `users`, selecting `safeDiv` of a `DURATION` literal and a column."""
    return Pipeline(
        stages=[
            Source(
                table=Users(),
                columns=[
                    SourceSelectable(
                        alias="ratio",
                        expression=SourceFunction(
                            name=Operation.SAFE_DIV,
                            arguments=[
                                LiteralValue(type=LiteralValueType.DURATION, value="PT1H"),
                                SourceColumnReference(column="a"),
                            ],
                        ),
                    )
                ],
            )
        ]
    )


_PIPELINE_UNSUPPORTED_ON_16_3_5 = {
    Usage(UsageCategory.TABLE, "users"),
    Usage(UsageCategory.FUNCTION, "safeDiv"),
    Usage(UsageCategory.LITERAL_TYPE, "DURATION"),
}


def test_check_raises_on_what_the_query_uses_and_the_backend_lacks() -> None:
    with pytest.raises(UnsupportedQueryError) as raised:
        _16_3_5.check(_pipeline())

    assert set(raised.value.unsupported) == _PIPELINE_UNSUPPORTED_ON_16_3_5
    assert "function 'safeDiv', supported from 17.2.0 (PFUN-36206)" in str(raised.value)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        _pipeline().model_dump(mode="json"),
        # A python mode dump holds enum members, named by their value all the same.
        _pipeline().model_dump(),
    ],
    ids=["json", "python"],
)
async def test_sending_a_dumped_query_raises_as_check_does(query: dict[str, Any]) -> None:
    with pytest.raises(UnsupportedQueryError) as raised:
        await adapt_query_to_backend(query, _Backend("16.3.5"))

    assert set(raised.value.unsupported) == _PIPELINE_UNSUPPORTED_ON_16_3_5
    assert all(type(usage.name) is str for usage in raised.value.unsupported)


def _pipeline_on_products(expression: LiteralValue) -> Pipeline:
    """A pipeline on `products`, needing no more than 15.0.0, selecting `expression`."""
    return Pipeline(
        stages=[
            Source(table=Products(), columns=[SourceSelectable(alias="a", expression=expression)])
        ]
    )


@pytest.mark.parametrize("name", [WindowOperation.RANK, WindowOperation.SUM])
def test_check_takes_a_window_function_name_as_no_scalar_function(name: WindowOperation) -> None:
    """It needs window functions, its name being no scalar function, as `supports` says."""
    pipeline = Pipeline(
        stages=[
            Source(table=Products()),
            AddColumns(
                columns=[
                    PreviousStageSelectable(
                        alias="w",
                        expression=PreviousStageWindowFunction(
                            frame=Frame(
                                type=FrameType.ROWS,
                                start=UnboundedPreceding(),
                                end=UnboundedFollowing(),
                                exclusion=FrameExclusion.NONE,
                            ),
                            function=PreviousStageWindowFunctionCall(name=name),
                        ),
                    )
                ]
            ),
        ]
    )

    with pytest.raises(UnsupportedQueryError) as raised:
        _at("15.0.4").check(pipeline)

    assert list(raised.value.unsupported) == [Usage(UsageCategory.KIND, "windowFunction")]
    _at("15.0.5").check(pipeline)


def test_check_takes_a_lone_table() -> None:
    """A table at the root is checked as a table, as `supports` and sending it do."""
    with pytest.raises(UnsupportedQueryError) as raised:
        _at("17.0.6").check(Users())

    assert list(raised.value.unsupported) == [Usage(UsageCategory.TABLE, "users")]


def test_check_takes_the_fields_of_a_lone_table() -> None:
    table = CompanyParameterRows(company_parameter_unique_name="CP", target_date=date(2026, 1, 31))

    with pytest.raises(UnsupportedQueryError) as raised:
        _16_3_5.check(table)

    assert list(raised.value.unsupported) == [
        Usage(UsageCategory.FIELD, "companyParameterRows.targetDate")
    ]


@pytest.mark.parametrize(("version", "supported"), [("16.3.6", False), ("16.3.7", True)])
def test_check_ignores_literal_values(version: str, supported: bool) -> None:
    """A value pydantic cannot serialize to JSON does not keep a query from being checked."""
    pipeline = _pipeline_on_products(LiteralValue(type=LiteralValueType.DURATION, value=object()))

    if supported:
        _at(version).check(pipeline)
    else:
        with pytest.raises(UnsupportedQueryError) as raised:
            _at(version).check(pipeline)
        assert list(raised.value.unsupported) == [
            Usage(UsageCategory.LITERAL_TYPE, LiteralValueType.DURATION.value)
        ]


def test_check_ignores_a_literal_value_shaped_like_a_query_node() -> None:
    """A literal value is data: what it holds is no table, kind, field or function used."""
    literal = LiteralValue(
        type=LiteralValueType.INTEGER,
        value=[{"kind": "function", "name": "safeDiv"}, {"table": {"kind": "users"}}],
    )

    _at("15.0.0").check(_pipeline_on_products(literal))
    assert set(_usages(literal.model_dump(mode="json"))) == {
        Usage(UsageCategory.KIND, "literal"),
        Usage(UsageCategory.FIELD, "literal.type"),
        Usage(UsageCategory.FIELD, "literal.value"),
        Usage(UsageCategory.LITERAL_TYPE, LiteralValueType.INTEGER.value),
    }


def test_check_passes_on_a_backend_supporting_the_query() -> None:
    _at("17.2.0").check(_pipeline())


def test_renamed_table_kinds_carry_no_requirement() -> None:
    """Rewriting them must not change what the query is checked against."""
    renamed = {kind for rename in _TABLE_KIND_RENAMES for kind in (rename.old, rename.new)}

    assert not {Usage(UsageCategory.TABLE, kind) for kind in renamed} & set(_REQUIREMENTS)


def _required(category: UsageCategory) -> set[str]:
    return {usage.name for usage in _REQUIREMENTS if usage.category is category}


def _assert_baseline_or_required(
    schema: Set[str],
    baseline: Set[str],
    category: UsageCategory,
    *,
    exempt: Set[str] = frozenset(),
) -> None:
    """Fail on any name of the schema neither in the baseline, exempt, nor required."""
    __tracebackhide__ = True
    missing = schema - baseline - exempt - _required(category)
    assert not missing, (
        f"{missing} added to the schema without a requirement: declare in"
        " `querycompat._REQUIREMENTS` the backend versions supporting it, or add it to the"
        " minimum version baseline here if the endpoint always had it."
    )


def _table_kinds() -> set[str]:
    return {
        kind
        for model in get_args(Table)
        for kind in get_args(model.model_fields["kind"].annotation)
    }


# What the endpoint shipped with in 15.0.0, which needs no requirement.
_BASELINE_TABLES = {"products", "productExtensionRows", "companyParameterRows", "datamart"}


def test_every_schema_table_kind_is_baseline_renamed_or_required() -> None:
    """A table added to the schema without a requirement fails here."""
    renamed = {kind for rename in _TABLE_KIND_RENAMES for kind in (rename.old, rename.new)}

    _assert_baseline_or_required(
        _table_kinds(), _BASELINE_TABLES, UsageCategory.TABLE, exempt=renamed
    )


def _schema_kinds() -> Iterator[tuple[str, type[BaseModel]]]:
    """Yield every table, stage and expression kind of the schema, with its model."""
    for model in vars(query_schema).values():
        if (
            isinstance(model, type)
            and issubclass(model, BaseModel)
            and "kind" in model.model_fields
        ):
            for kind in get_args(model.model_fields["kind"].annotation):
                yield kind, model


# What the endpoint shipped with in 15.0.0, which needs no requirement.
_BASELINE_KINDS = {
    *("pipeline", "source", "join", "filter", "aggregate", "distinct", "sort", "take"),
    *("addColumns", "removeColumns", "retainColumns"),
    *("columnReference", "selectable", "function", "literal", "order"),
}


def test_every_schema_stage_and_expression_kind_is_baseline_or_required() -> None:
    """A stage or expression added to the schema without a requirement fails here."""
    schema_kinds = {kind for kind, _ in _schema_kinds()} - _table_kinds()

    _assert_baseline_or_required(schema_kinds, _BASELINE_KINDS, UsageCategory.KIND)


# What the endpoint shipped with in 15.0.0, which needs no requirement, as "<kind>.<field>".
_BASELINE_FIELDS = {
    "pipeline.stages",
    *("source.table", "source.columns", "source.criteria"),
    *("join.type", "join.table", "join.columns", "join.criteria"),
    "filter.criteria",
    *("aggregate.columns", "aggregate.dimensions"),
    "sort.orders",
    "take.count",
    "addColumns.columns",
    "removeColumns.columns",
    "retainColumns.columns",
    *("columnReference.source", "columnReference.column"),
    *("selectable.expression", "selectable.alias"),
    *("function.name", "function.arguments"),
    *("literal.type", "literal.value"),
    *("order.expression", "order.direction"),
    "productExtensionRows.productExtensionName",
    "companyParameterRows.companyParameterUniqueName",
    *("datamart.datamartUniqueName", "datamart.currency", "datamart.uom"),
    *("datafeed.dataFeedUniqueName", "dataFeed.dataFeedUniqueName"),
    *("datasource.dataSourceUniqueName", "dataSource.dataSourceUniqueName"),
}


def test_every_schema_field_is_baseline_or_required() -> None:
    """A field added to the schema without a requirement fails here.

    Fields of a table or kind with a requirement come with it, so need none of their own: a
    field added to one after it shipped is not caught.
    """
    gated = _required(UsageCategory.TABLE) | _required(UsageCategory.KIND)
    fields = {
        _field_usage(kind, name, field).name
        for kind, model in _schema_kinds()
        if kind not in gated
        for name, field in model.model_fields.items()
        if name != "kind"
    }

    _assert_baseline_or_required(fields, _BASELINE_FIELDS, UsageCategory.FIELD)


def _products_with(*stages: dict[str, Any]) -> dict[str, Any]:
    return {
        "kind": "pipeline",
        "stages": [{"kind": "source", "table": _table("products")}, *stages],
    }


def _column(name: str) -> dict[str, Any]:
    return {"kind": "columnReference", "source": "previousStage", "column": name}


_WINDOW_RANK = {
    "kind": "windowFunction",
    "frame": {
        "type": "rows",
        "start": {"type": "unbounded", "direction": "PRECEDING"},
        "end": {"type": "currentRow"},
        "exclusion": "NONE",
    },
    "orders": [{"kind": "order", "expression": _column("sku"), "direction": "ASC_NULLS_LAST"}],
    "function": {"kind": "function", "name": "rank", "arguments": []},
}


def _add_column(expression: dict[str, Any]) -> dict[str, Any]:
    return {
        "kind": "addColumns",
        "columns": [{"kind": "selectable", "expression": expression, "alias": "x"}],
    }


def _source_column(kind: str, **fields: str) -> dict[str, Any]:
    return {
        "kind": "pipeline",
        "stages": [
            {
                "kind": "source",
                "table": {"kind": "quoteLineItems", "quoteUniqueName": "Q"},
                "columns": [
                    {
                        "kind": "selectable",
                        "expression": {"kind": kind, "source": "table", **fields},
                        "alias": "x",
                    }
                ],
            }
        ],
    }


def _company_parameter_rows(target_date: str | None) -> dict[str, Any]:
    table = {
        "kind": "companyParameterRows",
        "companyParameterUniqueName": "CP",
        "targetDate": target_date,
    }
    return {"kind": "pipeline", "stages": [{"kind": "source", "table": table}]}


_JOIN_PIPELINE = _products_with(
    {
        "kind": "join",
        "type": "INNER",
        "pipeline": {
            "kind": "pipeline",
            "stages": [{"kind": "source", "table": _table("products")}],
        },
        "criteria": {"kind": "literal", "type": "BOOLEAN", "value": True},
    }
)

# Query using the kind or field, the usage it reports, releases having it, releases predating it.
_KIND_AND_FIELD_HISTORY: list[tuple[dict[str, Any], Usage, list[str], list[str]]] = [
    (
        _products_with(_add_column(_WINDOW_RANK)),
        Usage(UsageCategory.KIND, "windowFunction"),
        ["15.0.5", "15.1.0"],
        ["15.0.4"],
    ),
    *(
        (
            _source_column(kind, **fields),
            Usage(UsageCategory.KIND, kind),
            ["15.0.6", "15.1.0"],
            ["15.0.5"],
        )
        for kind, fields in (
            ("inputColumnReference", {"inputName": "I", "column": "c"}),
            ("outputColumnReference", {"elementName": "E", "column": "c"}),
            ("calculationResultColumnReference", {"elementName": "E"}),
            ("activeCalculationResultColumnReference", {"elementName": "E"}),
            ("previousCalculationResultColumnReference", {"elementName": "E"}),
        )
    ),
    (
        _products_with(
            {
                "kind": "selectColumns",
                "columns": [{"kind": "selectable", "expression": _column("sku"), "alias": "s"}],
            }
        ),
        Usage(UsageCategory.KIND, "selectColumns"),
        ["15.1.0", "16.0.0"],
        ["15.0.6"],
    ),
    (
        _company_parameter_rows("2026-10-14"),
        Usage(UsageCategory.FIELD, "companyParameterRows.targetDate"),
        ["15.3.22", "16.3.6", "17.0.0"],
        ["15.3.21", "16.3.5"],
    ),
    (
        _JOIN_PIPELINE,
        Usage(UsageCategory.FIELD, "join.pipeline"),
        ["16.3.10", "17.0.1", "17.1.0"],
        ["16.3.9", "17.0.0", "15.3.30"],
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query,version",
    [
        (query, version)
        for query, _, supported, _ in _KIND_AND_FIELD_HISTORY
        for version in supported
    ],
)
async def test_a_kind_or_field_is_accepted_from_the_release_that_brought_it(
    query: dict[str, Any], version: str
) -> None:
    assert await adapt_query_to_backend(query, _Backend(version)) == query


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query,usage,version",
    [
        (query, usage, version)
        for query, usage, _, unsupported in _KIND_AND_FIELD_HISTORY
        for version in unsupported
    ],
)
async def test_a_kind_or_field_is_rejected_by_backends_predating_it(
    query: dict[str, Any], usage: Usage, version: str
) -> None:
    with pytest.raises(UnsupportedQueryError) as raised:
        await adapt_query_to_backend(query, _Backend(version))

    assert usage in raised.value.unsupported


@pytest.mark.asyncio
async def test_a_null_field_is_not_a_use_of_it() -> None:
    """A model dumped without `exclude_none` sends unset fields as null."""
    query = _company_parameter_rows(None)

    assert await adapt_query_to_backend(query, _never_asked) == query


@pytest.mark.asyncio
async def test_a_join_against_a_table_needs_no_recent_backend() -> None:
    query = _products_with(
        {
            "kind": "join",
            "type": "INNER",
            "table": _table("products"),
            "criteria": {"kind": "literal", "type": "BOOLEAN", "value": True},
        }
    )

    assert await adapt_query_to_backend(query, _never_asked) == query


_ORDER = {"kind": "order", "expression": _column("sku"), "direction": "ASC_NULLS_LAST"}


def _function_query(name: str) -> dict[str, Any]:
    arguments = [_ORDER] if name in ("percentRankOver", "cumeDistOver") else []
    return _products_with(_add_column({"kind": "function", "name": name, "arguments": arguments}))


_MATH_FUNCTIONS = (
    "acos",
    "asin",
    "atan",
    "atan2",
    "cos",
    "sin",
    "tan",
    "cbrt",
    "ceil",
    "floor",
    "degrees",
    "radians",
    "factorial",
    "ln",
    "log",
    "pi",
    "power",
    "random",
    "round",
    "sign",
    "trunc",
    "width_bucket",
)

# Function, releases having it, releases predating it.
_FUNCTION_HISTORY: list[tuple[str, list[str], list[str]]] = [
    *((name, ["15.1.0", "16.0.0"], ["15.0.6"]) for name in _MATH_FUNCTIONS),
    *(
        (name, ["15.3.17", "16.2.3", "16.3.0"], ["15.3.16", "16.2.2"])
        for name in ("greatest", "least")
    ),
    *(
        (name, ["16.3.7", "17.0.0"], ["16.3.6", "15.3.30"])
        for name in ("dateOnlyToday", "dateTimeNow")
    ),
    # PFUN-35990 had them in 16.3.16, 17.0.7 and 17.0.8 before reverting them: rejected too.
    *(
        (name, ["17.2.0", "18.0.0"], ["16.3.16", "16.3.22", "17.0.7", "17.0.8", "17.1.4"])
        for name in ("safeDiv", "percentRankOver", "cumeDistOver")
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name,version",
    [(name, version) for name, supported, _ in _FUNCTION_HISTORY for version in supported],
)
async def test_a_function_is_accepted_from_the_release_that_brought_it(
    name: str, version: str
) -> None:
    query = _function_query(name)

    assert await adapt_query_to_backend(query, _Backend(version)) == query


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "name,version",
    [(name, version) for name, _, unsupported in _FUNCTION_HISTORY for version in unsupported],
)
async def test_a_function_is_rejected_by_backends_predating_it(name: str, version: str) -> None:
    with pytest.raises(UnsupportedQueryError) as raised:
        await adapt_query_to_backend(_function_query(name), _Backend(version))

    assert list(raised.value.unsupported) == [Usage(UsageCategory.FUNCTION, name)]


@pytest.mark.asyncio
@pytest.mark.parametrize("type_,value", [("DURATION", "PT1H"), ("PERIOD", "P1M")])
@pytest.mark.parametrize(
    "version,supported", [("16.3.7", True), ("17.0.0", True), ("16.3.6", False), ("15.3.30", False)]
)
async def test_duration_and_period_literals_need_relative_dates(
    type_: str, value: str, version: str, supported: bool
) -> None:
    query = _products_with(_add_column({"kind": "literal", "type": type_, "value": value}))

    if supported:
        assert await adapt_query_to_backend(query, _Backend(version)) == query
    else:
        with pytest.raises(UnsupportedQueryError, match=f"literal type '{type_}'"):
            await adapt_query_to_backend(query, _Backend(version))


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["rank", "percentRank", "cumeDist", "sum"])
async def test_the_function_a_window_applies_is_not_checked_as_a_scalar_one(name: str) -> None:
    """Window functions date from 15.0.5, whatever scalar function shares their name."""
    window = {**_WINDOW_RANK, "function": {"kind": "function", "name": name, "arguments": []}}
    query = _products_with(_add_column(window))

    assert await adapt_query_to_backend(query, _Backend("15.0.5")) == query


@pytest.mark.asyncio
async def test_scalar_functions_in_window_arguments_are_checked() -> None:
    power = {"kind": "function", "name": "power", "arguments": [_column("price"), _column("qty")]}
    window = {**_WINDOW_RANK, "function": {"kind": "function", "name": "sum", "arguments": [power]}}

    with pytest.raises(UnsupportedQueryError) as raised:
        await adapt_query_to_backend(_products_with(_add_column(window)), _Backend("15.0.6"))

    assert list(raised.value.unsupported) == [Usage(UsageCategory.FUNCTION, "power")]


# What the endpoint shipped with in 15.0.0, which needs no requirement.
_BASELINE_FUNCTIONS = {
    *("and", "or", "not"),
    *("sum", "avg", "min", "max", "countAll", "countNonNull", "countDistinctNonNull"),
    *("caseWhen", "coalesce", "nullIf"),
    *("equal", "notEqual", "equalNullAware", "notEqualNullAware"),
    *("lessThan", "lessOrEqual", "greaterThan", "greaterOrEqual"),
    *("like", "ilike", "notLike", "notIlike"),
    *("in", "notIn", "isNull", "isNotNull", "isTrue", "isFalse"),
    *("concat", "substring", "upper", "lower", "trim", "length", "locate"),
    *("plus", "minus", "multiply", "div", "mod", "abs", "exp"),
    *("castAsInteger", "castAsReal", "castAsString", "castAsBoolean"),
    *("castAsDateOnly", "castAsDateTime"),
}
_BASELINE_LITERAL_TYPES = {"INTEGER", "REAL", "DATE_ONLY", "DATETIME", "STRING", "BOOLEAN"}


def test_the_baseline_has_the_51_functions_of_15_0_0() -> None:
    assert len(_BASELINE_FUNCTIONS) == 51
    assert not _BASELINE_FUNCTIONS & _required(UsageCategory.FUNCTION)


def test_every_schema_function_is_baseline_or_required() -> None:
    """A function added to the schema without a requirement fails here."""
    functions = {
        member.value for enum in (Operation, OperationAgg, RankOverOperation) for member in enum
    }

    _assert_baseline_or_required(functions, _BASELINE_FUNCTIONS, UsageCategory.FUNCTION)


def test_every_schema_literal_type_is_baseline_or_required() -> None:
    """A literal type added to the schema without a requirement fails here."""
    literal_types = {member.value for member in LiteralValueType}

    _assert_baseline_or_required(literal_types, _BASELINE_LITERAL_TYPES, UsageCategory.LITERAL_TYPE)
