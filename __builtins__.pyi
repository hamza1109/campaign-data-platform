# Tells VS Code (Pylance) about the globals Databricks notebooks provide
# automatically: spark, dbutils, display. Only used by the editor.
from databricks.sdk.runtime import *  # noqa: F403
