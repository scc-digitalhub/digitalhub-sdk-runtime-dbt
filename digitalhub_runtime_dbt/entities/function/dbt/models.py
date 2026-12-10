# SPDX-FileCopyrightText: © 2025 DSLab - Fondazione Bruno Kessler
#
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from typing import ClassVar

from digitalhub.plugins import HandlerSourceCode


class DbtSourceCode(HandlerSourceCode):
    """Source code model for dbt functions."""

    DEFAULT_LANG: ClassVar[str | None] = "sql"
    LANGS: ClassVar[tuple[str, ...] | None] = ("sql", "python")
