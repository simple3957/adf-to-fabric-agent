"""The steps of a translated script, as the conversion options (``agent/assist/options.py``) and their trial in Fabric
(``agent/assist/trial.py``) see them (2026-11-23).

Every translator (U-SQL ``usql.py``, mapping data flows ``dataflow.py``, SSIS ``ssis.py``) lists its steps in order with their role:

* ``source``    reads data; ``schema`` is the Spark ``StructType(...)`` code of what it reads (None when the rules did not read the
                declaration). A trial replaces it with generated rows of that schema, so no client data is read.
* ``transform`` computes the DataFrame ``output`` from DataFrames assigned before it; ``rule_code`` is the fixed rules' code (top-level
                Python, not indented), None when the rules do not translate it (``why`` says why).
* ``sink``      writes data; a trial never runs it.
* ``control``   a control-flow task (SSIS): no DataFrame to compare; options are offered but not tested on sample data.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

ROLES = ("source", "transform", "sink", "control")


@dataclass
class Step:
    key: str  # the same key drafts use: U-SQL '@rowset' / 'OUTPUT#n', a data flow step name, SSIS '<task path>' / '<data flow path>~<component>'
    role: str
    output: Optional[str] = None  # the Python variable the step assigns
    schema: Optional[str] = None  # source: StructType(...) code
    rule_code: Optional[str] = None  # transform: the fixed rules' code
    why: str = ""  # why the rules do not translate it
    text: str = ""  # the statement / component, as the model is shown it
    chosen: bool = False  # the code in the notebook is a conversion option a person chose over the rules
    outputs: list[str] = field(default_factory=list)  # every DataFrame variable it assigns (several for an SSIS Conditional Split / Multicast)

    def assigned(self) -> list[str]:
        return self.outputs or ([self.output] if self.output else [])
