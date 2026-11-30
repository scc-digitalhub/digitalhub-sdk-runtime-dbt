# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from digitalhub.plugins import Function, SourceEntityMixin
from digitalhub.utils.file_utils import eval_text_type

from digitalhub_runtime_dbt.entities.function.dbt.spec import FunctionSpecDbt


class FunctionDbt(SourceEntityMixin, Function[FunctionSpecDbt]):
    """
    FunctionDbt class.
    """

    def _is_inlineable_source(self, path: str) -> bool:
        return eval_text_type(path)
