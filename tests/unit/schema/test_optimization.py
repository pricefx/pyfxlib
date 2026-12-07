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

from pyfxlib.schema import LogicParameters

# Part of a `modelformulaparams` answer for a multitab dashboard, as a backend sends it.
_ANSWER = {
    "contextParameters": [
        {
            "name": "OptionEntryInTab1",
            "label": "Option Entry in Tab1",
            "type": "OPTION",
            "url": None,
            "value": "blue_pill",
            "valueOptions": ["blue_pill", "red_pill"],
            "parameterConfig": {"labels": {"blue_pill": "Blue pill", "red_pill": "Red Pill"}},
            "formattingOptions": {"tab": "One"},
            "required": True,
            "readOnly": None,
            "inputs": [],
            "userGroupView": None,
        },
        {
            "name": "ConfiguratorInTab2",
            "label": "Inline Configurator in Tab2",
            "type": "INLINECONFIGURATOR",
            "url": "MC_Sample_Eval_EmbeddedConfigurator",
            "valueOptions": None,
            "parameterConfig": {},
            "formattingOptions": {"tab": "Two"},
            "inputs": [],
        },
        {
            "name": "Row",
            "label": "Row",
            "type": "ROW",
            "inputs": [{"name": "StringEntry", "type": "STRINGUSERENTRY", "readOnly": True}],
        },
    ],
    "formulaParameterReference": [],
    "isForm": False,
}


def test_a_logic_input_keeps_what_describes_it() -> None:
    option, configurator, row = LogicParameters.model_validate(_ANSWER).logic_inputs

    assert option.value == "blue_pill"
    assert option.value_options == ["blue_pill", "red_pill"]
    assert option.parameter_config == {"labels": {"blue_pill": "Blue pill", "red_pill": "Red Pill"}}
    assert option.formatting_options == {"tab": "One"}
    assert option.required is True
    assert configurator.url == "MC_Sample_Eval_EmbeddedConfigurator"
    assert configurator.formatting_options == {"tab": "Two"}
    assert row.inputs is not None
    assert [(i.name, i.read_only) for i in row.inputs] == [("StringEntry", True)]
