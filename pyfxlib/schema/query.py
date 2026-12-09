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

"""Pricefx query-related domain objects validators."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime
from enum import StrEnum, unique
from typing import (
    Any,
    ClassVar,
    final,
    Literal,
    Optional,
    Self,
    TYPE_CHECKING,
    TypeAlias,
)
import warnings

import pandas as pd
from pydantic import ConfigDict, Field, model_validator

from pyfxlib.schema.base import PfxCamelCaseModel


@unique
class Operator(StrEnum):
    """Logical operators for combining filter criteria."""

    AND = "and"
    OR = "or"
    NOT = "not"


@unique
class OperationAgg(StrEnum):
    """Operation aggregate class."""

    SUM = "sum"
    AVG = "avg"
    MIN = "min"
    MAX = "max"
    COUNT_ALL = "countAll"
    COUNT_NON_NULL = "countNonNull"
    COUNT_DISTINCT_NON_NULL = "countDistinctNonNull"


@unique
class Operation(StrEnum):
    """Operation class."""

    AND = "and"
    OR = "or"
    NOT = "not"
    ABS = "abs"
    EXP = "exp"
    CASE_WHEN = "caseWhen"
    COALESCE = "coalesce"
    NULL_IF = "nullIf"
    LESS_THAN = "lessThan"
    LESS_OR_EQUAL = "lessOrEqual"
    GREATER_THAN = "greaterThan"
    GREATER_OR_EQUAL = "greaterOrEqual"
    EQUAL = "equal"
    EQUAL_NULL_AWARE = "equalNullAware"
    NOT_EQUAL = "notEqual"
    NOT_EQUAL_NULL_AWARE = "notEqualNullAware"
    LIKE = "like"
    ILIKE = "ilike"
    NOT_LIKE = "notLike"
    NOT_ILIKE = "notIlike"
    IN = "in"
    NOT_IN = "notIn"
    IS_NULL = "isNull"
    IS_NOT_NULL = "isNotNull"
    IS_TRUE = "isTrue"
    IS_FALSE = "isFalse"
    CONCAT = "concat"
    SUBSTRING = "substring"
    UPPER = "upper"
    LOWER = "lower"
    TRIM = "trim"
    LENGTH = "length"
    LOCATE = "locate"
    PLUS = "plus"
    MINUS = "minus"
    MULTIPLY = "multiply"
    DIV = "div"
    SAFE_DIV = "safeDiv"
    MOD = "mod"
    CAST_AS_INTEGER = "castAsInteger"
    CAST_AS_BOOLEAN = "castAsBoolean"
    CAST_AS_DATE_ONLY = "castAsDateOnly"
    CAST_AS_DATE_TIME = "castAsDateTime"
    CAST_AS_REAL = "castAsReal"
    CAST_AS_STRING = "castAsString"
    CBRT = "cbrt"
    CEIL = "ceil"
    DEGREES = "degrees"
    FACTORIAL = "factorial"
    FLOOR = "floor"
    GREATEST = "greatest"
    LEAST = "least"
    LN = "ln"
    LOG = "log"
    PI = "pi"
    POWER = "power"
    RADIANS = "radians"
    ROUND = "round"
    SIGN = "sign"
    TRUNC = "trunc"
    RANDOM = "random"
    # Spelled snake_case in the DTO switch, unlike every other name there.
    WIDTH_BUCKET = "width_bucket"
    ACOS = "acos"
    ASIN = "asin"
    ATAN = "atan"
    ATAN2 = "atan2"
    COS = "cos"
    SIN = "sin"
    TAN = "tan"
    DATE_ONLY_TODAY = "dateOnlyToday"
    DATE_TIME_NOW = "dateTimeNow"


@unique
class WindowOperation(StrEnum):
    """Functions the DTO dispatches through FunctionDTO's window overload.

    A disjoint set from Operation: the window overload rejects every scalar name, and the
    scalar overload rejects the ranking ones.
    """

    AVG = "avg"
    COUNT_ALL = "countAll"
    COUNT_NON_NULL = "countNonNull"
    CUME_DIST = "cumeDist"
    DENSE_RANK = "denseRank"
    FIRST_VALUE = "firstValue"
    LAG = "lag"
    LAST_VALUE = "lastValue"
    LEAD = "lead"
    MAX = "max"
    MIN = "min"
    NTH_VALUE = "nthValue"
    NTILE = "ntile"
    PERCENT_RANK = "percentRank"
    RANK = "rank"
    ROW_NUMBER = "rowNumber"
    SUM = "sum"


@unique
class RankOverOperation(StrEnum):
    """Ranking functions taking a sort order as their single argument, outside any window."""

    PERCENT_RANK_OVER = "percentRankOver"
    CUME_DIST_OVER = "cumeDistOver"


@unique
class FilterOperator(StrEnum):
    """Filter operators for search criteria."""

    EQUALS = "equals"
    IEQUALS = "iEquals"
    NOTEQUAL = "notEqual"
    INOTEQUAL = "iNotEqual"
    GREATERTHAN = "greaterThan"
    GREATEROREQUAL = "greaterOrEqual"
    LESSOREQUAL = "lessOrEqual"
    LESSTHAN = "lessThan"
    ISNULL = "isNull"
    NOTNULL = "notNull"
    CONTAINS = "contains"
    ICONTAINS = "iContains"
    CONTAINSPATTERN = "containsPattern"
    ICONTAINSPATTERN = "iContainsPattern"
    NOTCONTAINS = "notContains"
    INOTCONTAINS = "iNotContains"
    STARTSWITH = "startsWith"
    ISTARTSWITH = "iStartsWith"
    NOTSTARTSWITH = "notStartsWith"
    INOTSTARTSWITH = "iNotStartsWith"
    ENDSWITH = "endsWith"
    IENDSWITH = "iEndsWith"
    NOTENDSWITH = "notEndsWith"
    INOTENDSWITH = "iNotEndsWith"
    BETWEEN = "between"
    BETWEENINCLUSIVE = "betweenInclusive"
    IBETWEEN = "iBetween"
    IBETWEENINCLUSIVE = "iBetweenInclusive"
    INSET = "inSet"
    NOTINSET = "notInSet"


NUMERIC_FILTERS = [
    FilterOperator.EQUALS,
    FilterOperator.NOTEQUAL,
    FilterOperator.GREATERTHAN,
    FilterOperator.LESSTHAN,
    FilterOperator.GREATEROREQUAL,
    FilterOperator.LESSOREQUAL,
    FilterOperator.ISNULL,
    FilterOperator.NOTNULL,
    FilterOperator.BETWEEN,
    FilterOperator.BETWEENINCLUSIVE,
    FilterOperator.INSET,
    FilterOperator.NOTINSET,
]

DATE_FILTERS = [
    FilterOperator.EQUALS,
    FilterOperator.NOTEQUAL,
    FilterOperator.GREATERTHAN,
    FilterOperator.LESSTHAN,
    FilterOperator.GREATEROREQUAL,
    FilterOperator.LESSOREQUAL,
    FilterOperator.ISNULL,
    FilterOperator.NOTNULL,
    FilterOperator.BETWEEN,
    FilterOperator.BETWEENINCLUSIVE,
]

STRING_FILTERS = [
    FilterOperator.EQUALS,
    FilterOperator.IEQUALS,
    FilterOperator.NOTEQUAL,
    FilterOperator.INOTEQUAL,
    FilterOperator.ISNULL,
    FilterOperator.NOTNULL,
    FilterOperator.CONTAINS,
    FilterOperator.ICONTAINS,
    FilterOperator.CONTAINSPATTERN,
    FilterOperator.ICONTAINSPATTERN,
    FilterOperator.NOTCONTAINS,
    FilterOperator.INOTCONTAINS,
    FilterOperator.STARTSWITH,
    FilterOperator.ISTARTSWITH,
    FilterOperator.NOTSTARTSWITH,
    FilterOperator.INOTSTARTSWITH,
    FilterOperator.ENDSWITH,
    FilterOperator.IENDSWITH,
    FilterOperator.NOTENDSWITH,
    FilterOperator.INOTENDSWITH,
    FilterOperator.IBETWEEN,
    FilterOperator.IBETWEENINCLUSIVE,
    FilterOperator.INSET,
    FilterOperator.NOTINSET,
]


class FieldRule(PfxCamelCaseModel):
    """FieldRule class for query criteria on a given field."""

    field_name: str
    operator: FilterOperator
    value: Optional[Any] = None
    start: Optional[Any] = None
    end: Optional[Any] = None


class AdvancedCriteria(PfxCamelCaseModel):
    """AdvancedCriteria class for combining multiple FieldRules with logical operators."""

    operator: Operator
    criteria: Sequence[FieldRule | AdvancedCriteria]
    constructor: Literal["AdvancedCriteria"] = Field(
        default="AdvancedCriteria", alias="_constructor"
    )

    @classmethod
    def from_dict(
        cls, filters: dict[str, Any], filter_aggregator: Operator = Operator.AND
    ) -> AdvancedCriteria:
        """Build an equality criteria from a simple `{field: value}` dict.

        Args:
            filters: mapping of field name to expected value (equality match)
            filter_aggregator: how the per-field equality checks are combined (default: `and`)
        """
        return cls(
            operator=filter_aggregator,
            criteria=[
                FieldRule(field_name=field_name, operator=FilterOperator.EQUALS, value=value)
                for field_name, value in filters.items()
            ],
        )

    @classmethod
    def from_filters(
        cls,
        filters: FilterLike,
        filter_aggregator: Operator = Operator.AND,
    ) -> AdvancedCriteria:
        """Normalize a `dict`, a sequence of rules/criteria, or an `AdvancedCriteria`.

        Args:
            filters: a `{field: value}` dict (equality match per key), a sequence of
                `FieldRule`/`AdvancedCriteria` (nested criteria are kept as-is), or an
                already-built `AdvancedCriteria` (returned as-is).
            filter_aggregator: how multiple conditions are combined, for the
                `dict`/sequence forms (default: `and`). Ignored for `AdvancedCriteria`.
        """
        if isinstance(filters, AdvancedCriteria):
            return filters
        if isinstance(filters, dict):
            return cls.from_dict(filters, filter_aggregator)
        return cls(operator=filter_aggregator, criteria=list(filters))


AdvancedCriteria.model_rebuild()

FilterLike: TypeAlias = dict[str, Any] | Sequence[FieldRule | AdvancedCriteria] | AdvancedCriteria


@unique
class LiteralValueType(StrEnum):
    """Type of a literal value in a query.

    A subset of the result column types, and spelled differently: `DATETIME` here, but
    `DATE_TIME` in `ResultColumnType`.
    """

    INTEGER = "INTEGER"
    REAL = "REAL"
    DATE_ONLY = "DATE_ONLY"
    DATETIME = "DATETIME"
    STRING = "STRING"
    BOOLEAN = "BOOLEAN"
    # ISO-8601 strings, e.g. "PT1H30M" and "P1Y2M"
    DURATION = "DURATION"
    PERIOD = "PERIOD"


@unique
class ResultColumnType(StrEnum):
    """Type of a column in the result of a query."""

    INTEGER = "INTEGER"
    REAL = "REAL"
    DATE_ONLY = "DATE_ONLY"
    DATE_TIME = "DATE_TIME"
    STRING = "STRING"
    BOOLEAN = "BOOLEAN"
    OTHER = "OTHER"

    def to_py_type(self) -> Any:
        """Convert the ResultColumnType to a Python type."""
        if self == ResultColumnType.DATE_ONLY:
            return date
        if self == ResultColumnType.DATE_TIME:
            return datetime
        if self == ResultColumnType.INTEGER:
            return int
        if self == ResultColumnType.REAL:
            return float
        if self == ResultColumnType.BOOLEAN:
            return bool
        # Fall back to str parsing by default
        return str

    def to_pandas_type(self) -> Any:
        """Convert the ResultColumnType to a Pandas type.

        Same as to_py_type, except that date and datetime types are converted to datetime64[ns]
        and nullable dtypes are used, so that NULL values coming back from the query are kept
        as NA instead of raising (INTEGER) or being silently cast (STRING, BOOLEAN).
        """
        if self in [ResultColumnType.DATE_ONLY, ResultColumnType.DATE_TIME]:
            return "datetime64[ns]"
        if self == ResultColumnType.INTEGER:
            return "Int64"
        if self == ResultColumnType.REAL:
            # float64 already represents NULL as NaN, so it needs no nullable dtype
            return float
        if self == ResultColumnType.BOOLEAN:
            return "boolean"
        if self == ResultColumnType.STRING:
            return "string"
        # Leave anything else as-is, so that structured values are not stringified
        return "object"


if TYPE_CHECKING:
    # Deprecated: use ResultColumnType. Defined for type checkers only, so that at runtime the
    # name goes through __getattr__ below and warns.
    LiteralType = ResultColumnType


def _resolve_deprecated_attribute(module: str, name: str) -> Any:
    """Resolve a deprecated attribute of `module`, warning the code that accessed it.

    Shared by the module `__getattr__` of this module and of `pyfxlib.schema`, which re-exports
    the same names: `stacklevel` skips this helper and the `__getattr__` calling it.
    """
    if name == "LiteralType":
        warnings.warn(
            "LiteralType is deprecated and will be removed in the next major version: use"
            " ResultColumnType for result columns, and LiteralValueType for literal values.",
            DeprecationWarning,
            stacklevel=3,
        )
        return ResultColumnType
    if name == "CompanyParametersRows":
        warnings.warn(
            "CompanyParametersRows is deprecated and will be removed in the next major version:"
            " use CompanyParameterRows.",
            DeprecationWarning,
            stacklevel=3,
        )
        return CompanyParameterRows
    raise AttributeError(f"module {module!r} has no attribute {name!r}")


def __getattr__(name: str) -> Any:
    """Resolve deprecated module attributes, warning about each use."""
    return _resolve_deprecated_attribute(__name__, name)


@unique
class TableGroup(StrEnum):
    """The database a table lives in: a query cannot join tables of different groups."""

    # Price Analyzer: datamarts, data sources, data feeds, rollups and model tables.
    PA = "PA"
    # Price Builder: master data, pricing and documents.
    PB = "PB"


class QueryTable(PfxCamelCaseModel):
    """Base of the Query API tables, which each set `kind` as a literal with a default.

    Not meant to be subclassed outside pyfxlib: queries only accept the tables of `Table`.
    """

    group: ClassVar[TableGroup]

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        """Reject a table model without a default kind or a group when defined, not when used."""
        super().__pydantic_init_subclass__(**kwargs)
        cls.default_kind()
        try:
            cls.group
        except AttributeError:
            raise TypeError(f"{cls.__name__} is not a Query API table: it has no group") from None

    @classmethod
    def default_kind(cls) -> str:
        """The kind a table of this model is sent with, unless set otherwise.

        Raises:
            TypeError: on a model with no default kind, such as `QueryTable` itself.
        """
        field = cls.model_fields.get("kind")
        if field is None or not isinstance(field.default, str):
            raise TypeError(f"{cls.__name__} is not a Query API table: it has no default kind")
        return field.default


@final
class CompanyParameterTables(QueryTable):
    """Company parameter tables table."""

    group = TableGroup.PB

    kind: Literal["companyParameterTables"] = "companyParameterTables"


@final
class CompanyParameterRows(QueryTable):
    """Company parameters rows table."""

    group = TableGroup.PB

    kind: Literal["companyParameterRows"] = "companyParameterRows"
    company_parameter_unique_name: str
    target_date: Optional[date] = None


if TYPE_CHECKING:
    # Deprecated: use CompanyParameterRows, named after its kind. Defined for type checkers
    # only, so that at runtime the name goes through __getattr__ above and warns.
    CompanyParametersRows = CompanyParameterRows


@final
class Customers(QueryTable):
    """Customers table."""

    group = TableGroup.PB

    kind: Literal["customers"] = "customers"


@final
class Sellers(QueryTable):
    """Sellers table."""

    group = TableGroup.PB

    kind: Literal["sellers"] = "sellers"


@final
class ActionItems(QueryTable):
    """Action items table."""

    group = TableGroup.PB

    kind: Literal["actionItems"] = "actionItems"


@final
class Products(QueryTable):
    """Products table."""

    group = TableGroup.PB

    kind: Literal["products"] = "products"


@final
class ProductCompetitions(QueryTable):
    """Product competitions table."""

    group = TableGroup.PB

    kind: Literal["productCompetitions"] = "productCompetitions"


@final
class ProductReferences(QueryTable):
    """Product references table."""

    group = TableGroup.PB

    kind: Literal["productReferences"] = "productReferences"


@final
class ProductBillOfMaterials(QueryTable):
    """Product bill of materials table."""

    group = TableGroup.PB

    kind: Literal["productBillOfMaterials"] = "productBillOfMaterials"


@final
class JobStatusTrackers(QueryTable):
    """Job status trackers table."""

    group = TableGroup.PB

    kind: Literal["jobStatusTrackers"] = "jobStatusTrackers"


@final
class ProductExtensionRows(QueryTable):
    """Product extension rows table."""

    group = TableGroup.PB

    kind: Literal["productExtensionRows"] = "productExtensionRows"
    product_extension_name: str


@final
class CustomerExtensionRows(QueryTable):
    """Customer extension rows table."""

    group = TableGroup.PB

    kind: Literal["customerExtensionRows"] = "customerExtensionRows"
    customer_extension_name: str


@final
class SellerExtensionRows(QueryTable):
    """Seller extension rows table."""

    group = TableGroup.PB

    kind: Literal["sellerExtensionRows"] = "sellerExtensionRows"
    seller_extension_name: str


@final
class ConditionRecords(QueryTable):
    """Condition records table."""

    group = TableGroup.PB

    kind: Literal["conditionRecords"] = "conditionRecords"
    condition_record_set_unique_name: str


@final
class HistoricalConditionRecords(QueryTable):
    """Historical condition records table."""

    group = TableGroup.PB

    kind: Literal["historicalConditionRecords"] = "historicalConditionRecords"
    condition_record_set_unique_name: str


@final
class QuoteLineItems(QueryTable):
    """Quote line items table."""

    group = TableGroup.PB

    kind: Literal["quoteLineItems"] = "quoteLineItems"
    quote_unique_name: str


@final
class RebateLineItems(QueryTable):
    """Rebate line items table."""

    group = TableGroup.PB

    kind: Literal["rebateLineItems"] = "rebateLineItems"
    rebate_unique_name: str


@final
class ContractLineItems(QueryTable):
    """Contract line items table."""

    group = TableGroup.PB

    kind: Literal["contractLineItems"] = "contractLineItems"
    contract_unique_name: str


@final
class CompensationLineItems(QueryTable):
    """Compensation line items table."""

    group = TableGroup.PB

    kind: Literal["compensationLineItems"] = "compensationLineItems"
    compensation_unique_name: str


@final
class Claims(QueryTable):
    """Claims table."""

    group = TableGroup.PB

    kind: Literal["claims"] = "claims"


@final
class ClaimLineItems(QueryTable):
    """Claim line items table."""

    group = TableGroup.PB

    kind: Literal["claimLineItems"] = "claimLineItems"
    claim_unique_name: str


@final
class CalculationGrids(QueryTable):
    """Calculation grids table."""

    group = TableGroup.PB

    kind: Literal["calculationGrids"] = "calculationGrids"


@final
class CalculationGridLineItems(QueryTable):
    """Calculation grid line items table."""

    group = TableGroup.PB

    kind: Literal["calculationGridLineItems"] = "calculationGridLineItems"
    calculation_grid_id: int


@final
class PriceLists(QueryTable):
    """Price lists table."""

    group = TableGroup.PB

    kind: Literal["priceLists"] = "priceLists"


@final
class PriceListLineItems(QueryTable):
    """Price list items table."""

    group = TableGroup.PB

    kind: Literal["priceListLineItems"] = "priceListLineItems"
    price_list_id: int


@final
class PriceGrids(QueryTable):
    """Price grids table."""

    group = TableGroup.PB

    kind: Literal["priceGrids"] = "priceGrids"


@final
class PriceGridLineItems(QueryTable):
    """Price grid line items table."""

    group = TableGroup.PB

    kind: Literal["priceGridLineItems"] = "priceGridLineItems"
    price_grid_id: int


@final
class RebateRecords(QueryTable):
    """Rebate records table."""

    group = TableGroup.PB

    kind: Literal["rebateRecords"] = "rebateRecords"
    rebate_record_set_id: int


@final
class CompensationRecords(QueryTable):
    """Compensation records table."""

    group = TableGroup.PB

    kind: Literal["compensationRecords"] = "compensationRecords"
    compensation_record_set_id: int


@final
class PADataSource(QueryTable):
    """Data source table.

    Backends from 16.3.11 / 17.0.2 added `dataSource`, deprecating `datasource` which they still
    accept (PFUN-35498). Both are accepted, so that answers from either generation of backend
    parse.

    Queries sent through a connection are adapted to the backend version, so `dataSource` still
    reaches older backends as `datasource`: see `pyfxlib.lowlevel.querycompat`.
    """

    group = TableGroup.PA

    kind: Literal["dataSource", "datasource"] = "dataSource"
    data_source_unique_name: str


@final
class PADatamart(QueryTable):
    """Datamart table."""

    group = TableGroup.PA

    kind: Literal["datamart"] = "datamart"
    datamart_unique_name: str
    currency: Optional[str] = None
    uom: Optional[str] = None


@final
class PADataFeed(QueryTable):
    """Data feed table.

    Backends from 16.3.11 / 17.0.2 renamed `datafeed` to `dataFeed` (PFUN-35498). Both are
    accepted, so that answers from either generation of backend parse.

    Queries sent through a connection are adapted to the backend version, so `dataFeed` still
    reaches older backends as `datafeed`: see `pyfxlib.lowlevel.querycompat`.
    """

    group = TableGroup.PA

    kind: Literal["dataFeed", "datafeed"] = "dataFeed"
    data_feed_unique_name: str


@final
class PAModelTable(QueryTable):
    """PA Model table."""

    group = TableGroup.PA

    kind: Literal["modelTable"] = "modelTable"
    model_unique_name: str
    table_name: str


@final
class PARollup(QueryTable):
    """PA Rollup table."""

    group = TableGroup.PA

    kind: Literal["rollup"] = "rollup"
    rollup_label: str


@final
class CustomForms(QueryTable):
    """Custom forms table."""

    group = TableGroup.PB

    kind: Literal["customForms"] = "customForms"
    custom_form_type_unique_name: str


@final
class Users(QueryTable):
    """Users table."""

    group = TableGroup.PB

    kind: Literal["users"] = "users"


Table: TypeAlias = (
    CompanyParameterTables
    | CompanyParameterRows
    | Products
    | ProductCompetitions
    | ProductReferences
    | ProductBillOfMaterials
    | Customers
    | Sellers
    | ActionItems
    | JobStatusTrackers
    | ProductExtensionRows
    | CustomerExtensionRows
    | SellerExtensionRows
    | ConditionRecords
    | HistoricalConditionRecords
    | QuoteLineItems
    | RebateLineItems
    | ContractLineItems
    | CompensationLineItems
    | Claims
    | ClaimLineItems
    | CalculationGrids
    | CalculationGridLineItems
    | PriceLists
    | PriceListLineItems
    | PriceGrids
    | PriceGridLineItems
    | RebateRecords
    | CompensationRecords
    | PADataFeed
    | PADataSource
    | PADatamart
    | PAModelTable
    | PARollup
    | CustomForms
    | Users
)
# All Selectables


@final
class SourceColumnReference(PfxCamelCaseModel):
    """Source column class."""

    kind: Literal["columnReference"] = "columnReference"
    source: Literal["table"] = "table"
    column: str


@final
class PreviousStageColumnReference(PfxCamelCaseModel):
    """Previous stage column class."""

    kind: Literal["columnReference"] = "columnReference"
    source: Literal["previousStage"] = "previousStage"
    column: str


@final
class PipelineColumnReference(PfxCamelCaseModel):
    """Joined pipeline column class."""

    kind: Literal["columnReference"] = "columnReference"
    source: Literal["pipeline"] = "pipeline"
    column: str


@final
class InputColumnReference(PfxCamelCaseModel):
    """Input column reference."""

    kind: Literal["inputColumnReference"] = "inputColumnReference"
    source: Literal["table"] = "table"
    input_name: str
    column: str


@final
class OutputColumnReference(PfxCamelCaseModel):
    """Output column reference."""

    kind: Literal["outputColumnReference"] = "outputColumnReference"
    source: Literal["table"] = "table"
    element_name: str
    column: str


@final
class CalculationResultColumnReference(PfxCamelCaseModel):
    """Calculation result column reference."""

    kind: Literal["calculationResultColumnReference"] = "calculationResultColumnReference"
    source: Literal["table"] = "table"
    element_name: str


@final
class ActiveCalculationResultColumnReference(PfxCamelCaseModel):
    """Active calculation result column reference."""

    kind: Literal["activeCalculationResultColumnReference"] = (
        "activeCalculationResultColumnReference"
    )
    source: Literal["table"] = "table"
    element_name: str


@final
class PreviousCalculationResultColumnReference(PfxCamelCaseModel):
    """Previous calculation result column reference."""

    kind: Literal["previousCalculationResultColumnReference"] = (
        "previousCalculationResultColumnReference"
    )
    source: Literal["table"] = "table"
    element_name: str


@final
class LiteralValue(PfxCamelCaseModel):
    """Literal class."""

    kind: Literal["literal"] = "literal"
    type: LiteralValueType
    value: Any


@unique
class FrameType(StrEnum):
    """Window frame type class. Lower-case on the wire, unlike the other enums."""

    ROWS = "rows"
    RANGE = "range"
    GROUP = "group"


@unique
class FrameExclusion(StrEnum):
    """Window frame exclusion class."""

    CURRENT_ROW = "CURRENT_ROW"
    GROUP = "GROUP"
    TIES = "TIES"
    NONE = "NONE"


@unique
class BoundDirection(StrEnum):
    """Window frame bound direction class."""

    PRECEDING = "PRECEDING"
    FOLLOWING = "FOLLOWING"


class UnboundedPreceding(PfxCamelCaseModel):
    """Window frame bound running from the start of the partition. Only valid as a start."""

    type: Literal["unbounded"] = "unbounded"
    direction: Literal[BoundDirection.PRECEDING] = BoundDirection.PRECEDING


class UnboundedFollowing(PfxCamelCaseModel):
    """Window frame bound running to the end of the partition. Only valid as an end."""

    type: Literal["unbounded"] = "unbounded"
    direction: Literal[BoundDirection.FOLLOWING] = BoundDirection.FOLLOWING


class OffsetBound(PfxCamelCaseModel):
    """Window frame bound at a fixed offset from the current row."""

    type: Literal["offset"] = "offset"
    offset: int
    direction: BoundDirection


class CurrentRowBound(PfxCamelCaseModel):
    """Window frame bound at the current row."""

    type: Literal["currentRow"] = "currentRow"


# The DTO rejects a frame starting at the end of the partition or ending at its start.
StartBound: TypeAlias = UnboundedPreceding | OffsetBound | CurrentRowBound
EndBound: TypeAlias = UnboundedFollowing | OffsetBound | CurrentRowBound


class Frame(PfxCamelCaseModel):
    """Window frame class.

    FrameDTO is a plain record rather than a QueryApiDTO, so unlike every other model here it
    carries no `kind`, and its bounds discriminate on `type`.
    """

    type: FrameType
    start: StartBound
    end: EndBound
    exclusion: FrameExclusion


class _ScalarFunction(PfxCamelCaseModel):
    """Fields and checks shared by the scalar function of every expression family.

    Each subclass narrows `arguments` to the expressions its family can address.
    """

    kind: Literal["function"] = "function"
    name: Operation
    arguments: Sequence[Any] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_in_values_are_literals(self) -> Self:
        # The DTO casts every `in`/`notIn` value to a literal: Expression.in does not take
        # expressions yet.
        if self.name in (Operation.IN, Operation.NOT_IN) and (
            len(self.arguments) < 2
            or not all(isinstance(value, LiteralValue) for value in self.arguments[1:])
        ):
            raise ValueError(f"{self.name} takes an expression followed by literal values")
        return self


@final
class PreviousStageWindowFunctionCall(PfxCamelCaseModel):
    """The function a window function applies over its frame."""

    kind: Literal["function"] = "function"
    name: WindowOperation
    arguments: list["PreviousStageExpression"] = Field(default_factory=list)


@final
class PreviousStageWindowFunction(PfxCamelCaseModel):
    """Window function class."""

    kind: Literal["windowFunction"] = "windowFunction"
    frame: Frame
    partitions: list["PreviousStageExpression"] = Field(default_factory=list)
    filter: Optional["PreviousStageExpression"] = None
    orders: list["Order"] = Field(default_factory=list)
    function: PreviousStageWindowFunctionCall


@final
class PreviousStageFunction(_ScalarFunction):
    """Function class."""

    arguments: list["PreviousStageExpression"] = Field(default_factory=list)


@final
class PreviousStageRankOverFunction(PfxCamelCaseModel):
    """Ranking function over a sort order, e.g. `percentRankOver(asc(a))`."""

    kind: Literal["function"] = "function"
    name: RankOverOperation
    arguments: list["Order"] = Field(min_length=1, max_length=1)


PreviousStageExpression: TypeAlias = (
    LiteralValue
    | PreviousStageColumnReference
    | PreviousStageWindowFunction
    | PreviousStageFunction
    | PreviousStageRankOverFunction
)


@final
class SourceFunction(_ScalarFunction):
    """Source Function class."""

    arguments: list["SourceExpression"] = Field(default_factory=list)


# Every expression addressable inside a source stage. The DTO has a single flat
# `ExpressionDTO` hierarchy and `FunctionDTO.arguments` is a plain `List<ExpressionDTO>`,
# so any reference kind nests at any depth. Which of them a given table actually accepts
# is a runtime check server-side (`switch (t) { case InputsColumns c -> ...; default ->
# throw }`), not something the wire format encodes.
SourceExpression: TypeAlias = (
    LiteralValue
    | SourceColumnReference
    | InputColumnReference
    | OutputColumnReference
    | CalculationResultColumnReference
    | ActiveCalculationResultColumnReference
    | PreviousCalculationResultColumnReference
    | SourceFunction
)


@final
class SourceSelectable(PfxCamelCaseModel):
    """Source Selectable class."""

    kind: Literal["selectable"] = "selectable"
    expression: SourceExpression
    alias: str


@final
class PreviousStageSelectable(PfxCamelCaseModel):
    """Selectable class."""

    kind: Literal["selectable"] = "selectable"
    expression: PreviousStageExpression
    alias: str


# Special case for aggregable expressions


@final
class PreviousStageFunctionAgg(PfxCamelCaseModel):
    """Function agg class."""

    kind: Literal["function"] = "function"
    name: OperationAgg
    arguments: list[PreviousStageExpression] = Field(default_factory=list)


@final
class AggregateScalarFunction(_ScalarFunction):
    """Scalar function over aggregates, e.g. `div(sum(a), sum(b))`.

    Its arguments are aggregate expressions themselves, so aggregates can sit at any depth
    under scalar functions, but never directly under another aggregate.
    """

    arguments: list["ExpressionAgg"] = Field(default_factory=list)


ExpressionAgg: TypeAlias = (
    LiteralValue | PreviousStageColumnReference | PreviousStageFunctionAgg | AggregateScalarFunction
)


@final
class PreviousStageSelectableAgg(PfxCamelCaseModel):
    """Selectable agg class."""

    kind: Literal["selectable"] = "selectable"
    expression: ExpressionAgg
    alias: str


# All the stage types


@final
class Source(PfxCamelCaseModel):
    """Source class."""

    kind: Literal["source"] = "source"
    table: Table
    columns: list[SourceSelectable] = Field(default_factory=list)
    criteria: Optional[SourceExpression] = None


@unique
class JoinType(StrEnum):
    """Join type class."""

    INNER = "INNER"
    LEFT_OUTER = "LEFT_OUTER"


@final
class JoinTableFunction(_ScalarFunction):
    """Function class for joins against a table."""

    arguments: list["JoinTableExpression"] = Field(default_factory=list)


JoinTableExpression: TypeAlias = (
    LiteralValue
    | PreviousStageColumnReference
    | SourceColumnReference
    | InputColumnReference
    | OutputColumnReference
    | CalculationResultColumnReference
    | ActiveCalculationResultColumnReference
    | PreviousCalculationResultColumnReference
    | JoinTableFunction
)


@final
class JoinTableSelectable(PfxCamelCaseModel):
    """Selectable class for joins against a table."""

    kind: Literal["selectable"] = "selectable"
    expression: JoinTableExpression
    alias: str


@final
class JoinPipelineFunction(_ScalarFunction):
    """Function class for joins against a pipeline."""

    arguments: list["JoinPipelineExpression"] = Field(default_factory=list)


JoinPipelineExpression: TypeAlias = (
    LiteralValue | PreviousStageColumnReference | PipelineColumnReference | JoinPipelineFunction
)


@final
class JoinPipelineSelectable(PfxCamelCaseModel):
    """Selectable class for joins against a pipeline."""

    kind: Literal["selectable"] = "selectable"
    expression: JoinPipelineExpression
    alias: str


@final
class JoinTable(PfxCamelCaseModel):
    """Join against a table."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["join"] = "join"
    table: Table
    type: JoinType
    columns: list[JoinTableSelectable] = Field(default_factory=list)
    criteria: JoinTableExpression


@final
class JoinPipeline(PfxCamelCaseModel):
    """Join against another pipeline."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["join"] = "join"
    pipeline: "Pipeline"
    type: JoinType
    columns: list[JoinPipelineSelectable] = Field(default_factory=list)
    criteria: JoinPipelineExpression


Join: TypeAlias = JoinTable | JoinPipeline


@final
class AddColumns(PfxCamelCaseModel):
    """Add columns class."""

    kind: Literal["addColumns"] = "addColumns"
    columns: list[PreviousStageSelectable] = Field(min_length=1)


@final
class RemoveColumns(PfxCamelCaseModel):
    """Remove columns class."""

    kind: Literal["removeColumns"] = "removeColumns"
    columns: list[str] = Field(min_length=1)


@final
class RetainColumns(PfxCamelCaseModel):
    """Retain columns class."""

    kind: Literal["retainColumns"] = "retainColumns"
    columns: list[str] = Field(min_length=1)


@final
class SelectColumns(PfxCamelCaseModel):
    """Select columns class."""

    kind: Literal["selectColumns"] = "selectColumns"
    columns: list[PreviousStageSelectable] = Field(min_length=1)


@final
class Filter(PfxCamelCaseModel):
    """Filter class."""

    kind: Literal["filter"] = "filter"
    criteria: PreviousStageExpression


@final
class Aggregate(PfxCamelCaseModel):
    """Aggregate class."""

    kind: Literal["aggregate"] = "aggregate"
    columns: list[PreviousStageSelectableAgg] = Field(min_length=1)
    dimensions: list[PreviousStageExpression] = Field(default_factory=list)


@final
class Distinct(PfxCamelCaseModel):
    """Distinct class."""

    kind: Literal["distinct"] = "distinct"


@final
class Take(PfxCamelCaseModel):
    """Take class."""

    kind: Literal["take"] = "take"
    count: int


@unique
class OrderDirection(StrEnum):
    """Order direction class."""

    ASC_NULLS_FIRST = "ASC_NULLS_FIRST"
    ASC_NULLS_LAST = "ASC_NULLS_LAST"
    DESC_NULLS_FIRST = "DESC_NULLS_FIRST"
    DESC_NULLS_LAST = "DESC_NULLS_LAST"


@final
class Order(PfxCamelCaseModel):
    """Order class."""

    kind: Literal["order"] = "order"
    expression: PreviousStageExpression
    direction: OrderDirection


@final
class Sort(PfxCamelCaseModel):
    """Sort class."""

    kind: Literal["sort"] = "sort"
    orders: list[Order] = Field(min_length=1)


Stage: TypeAlias = (
    Source
    | Join
    | AddColumns
    | RemoveColumns
    | RetainColumns
    | SelectColumns
    | Filter
    | Aggregate
    | Distinct
    | Take
    | Sort
)

###


@final
class Pipeline(PfxCamelCaseModel):
    """Pipeline class."""

    kind: Literal["pipeline"] = "pipeline"
    stages: list[Stage] = Field(min_length=1)


QueryModel: TypeAlias = (
    Table
    | Stage
    | Pipeline
    | SourceExpression
    | PreviousStageExpression
    | ExpressionAgg
    | JoinTableExpression
    | JoinPipelineExpression
    # Not covered by any alias above.
    | SourceSelectable
    | PreviousStageSelectable
    | PreviousStageSelectableAgg
    | JoinTableSelectable
    | JoinPipelineSelectable
    | Order
    | PreviousStageWindowFunctionCall
)


class QueryAnswer(PfxCamelCaseModel):
    """Result of the query."""

    query: Pipeline
    meta: QueryAnswerMeta
    rows: list[list[Any]]

    def to_pandas(self) -> pd.DataFrame:
        """Convert the result to a pandas DataFrame."""
        types_map = {}
        for col in self.meta.columns:
            types_map[col.name] = col.type.to_pandas_type()

        return pd.DataFrame(
            self.rows,
            columns=[col.name for col in self.meta.columns],
        ).astype(types_map)


class QueryAnswerMetaColumn(PfxCamelCaseModel):
    """Metadata for a column in the result of the query."""

    name: str
    type: ResultColumnType


class QueryAnswerMeta(PfxCamelCaseModel):
    """Metadata for the result of the query."""

    columns: list[QueryAnswerMetaColumn]
    tables: Optional[list[Table]] = None
