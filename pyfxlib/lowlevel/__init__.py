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

"""Low level functions of the pyfxlib library."""

from pyfxlib.lowlevel.connection import (
    ConnectionAsync,
    ConnectionComposed,
    ConnectionLocal,
    ConnectionRemote,
    ConnectionSync,
    NOTIFICATIONS_SINCE,
    QUERY_META_TABLES_SINCE,
)
from pyfxlib.lowlevel.querycompat import (
    Feature,
    QueryCompatibility,
    Requirement,
    UnsupportedQueryError,
    Usage,
    UsageCategory,
)

__all__: list[str] = [
    "ConnectionAsync",
    "ConnectionRemote",
    "ConnectionLocal",
    "ConnectionComposed",
    "ConnectionSync",
    "NOTIFICATIONS_SINCE",
    "QUERY_META_TABLES_SINCE",
    "Feature",
    "QueryCompatibility",
    "Requirement",
    "UnsupportedQueryError",
    "Usage",
    "UsageCategory",
]
