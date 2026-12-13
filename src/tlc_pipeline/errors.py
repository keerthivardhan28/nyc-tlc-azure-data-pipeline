"""Exceptions raised by the pipeline.

Every failure the pipeline can explain gets its own type and a message that
names the table, path or column at fault, because a stack trace from inside
Spark's analyzer is not an error message a human can act on.
"""

from __future__ import annotations


class PipelineError(RuntimeError):
    """Base class: something in the pipeline cannot continue."""


class MissingSourceError(PipelineError):
    """An input file or table the layer needs does not exist."""


class SchemaValidationError(PipelineError):
    """A DataFrame is missing columns the next step needs."""


class EmptyInputError(PipelineError):
    """The layer has nothing to process, so continuing would write empty tables."""
