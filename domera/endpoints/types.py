from typing import Annotated

from pydantic import Field


TargetName = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,62}$")]
SourceName = Annotated[str, Field(min_length=1, max_length=63, pattern=r"^[^\x00]+$")]
