"""Run the Databricks notebooks from Dagster.

Automated runs use a dedicated Databricks Git folder, `pipeline/campaign-data-platform`
in the user's home folder (created on first run). Before each run it is switched to `main` and
pulled, so Databricks always runs the latest merged code.
"""

from __future__ import annotations

import os
from datetime import timedelta

import dagster as dg
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service import jobs

REPO_FOLDER_NAME = "campaign-data-platform"


class DatabricksResource(dg.ConfigurableResource):
    """Connection to the Databricks workspace (OAuth login in the browser)."""

    host: str = dg.EnvVar("DATABRICKS_HOST")
    repo_url: str = "https://github.com/hamza1109/campaign-data-platform"
    branch: str = "main"

    def client(self) -> WorkspaceClient:
        return WorkspaceClient(host=f"https://{self.host}", auth_type="external-browser")

    def repo_path(self, client: WorkspaceClient) -> str:
        # A dedicated copy for automated runs, separate from the folder people edit,
        # so manual changes can never block or alter a scheduled run.
        user = client.current_user.me().user_name
        return f"/Users/{user}/pipeline/{REPO_FOLDER_NAME}"

    def sync_repo(self, context: dg.AssetExecutionContext, client: WorkspaceClient) -> str:
        """Create the pipeline Git folder if needed, then check out the branch and pull."""
        path = self.repo_path(client)
        # Look the Git folder up by path (repos.list doesn't return folders under /Users).
        try:
            repo_id = client.workspace.get_status(path).object_id
        except NotFound:
            context.log.info(f"Creating pipeline Git folder {path} from {self.repo_url}")
            client.workspace.mkdirs(path.rsplit("/", 1)[0])
            repo_id = client.repos.create(url=self.repo_url, provider="gitHub", path=path).id
        if repo_id is None:
            raise dg.Failure(f"Git folder has no ID: {path}")
        client.repos.update(repo_id, branch=self.branch)  # switch branch + pull
        repo = client.repos.get(repo_id)
        context.log.info(f"Git folder {path} on {repo.branch} @ {repo.head_commit_id}")
        return path

    def run_notebook(self, context: dg.AssetExecutionContext, relative_path: str) -> dict:
        """Run one notebook as a one-time Databricks job on serverless compute.

        Returns metadata (run link, result) to attach to every asset it produced.
        """
        client = self.client()
        repo = self.sync_repo(context, client)
        notebook = f"{repo}/{relative_path}"
        context.log.info(f"Starting Databricks run for {notebook}")

        waiter = client.jobs.submit(
            run_name=f"dagster: {relative_path}",
            tasks=[
                jobs.SubmitTask(
                    task_key="notebook",
                    notebook_task=jobs.NotebookTask(
                        notebook_path=notebook, source=jobs.Source.WORKSPACE
                    ),
                )
            ],
        )
        run = client.jobs.get_run(waiter.run_id)
        context.log.info(f"Follow the run in Databricks: {run.run_page_url}")

        try:
            finished = waiter.result(timeout=timedelta(minutes=30))  # pyright: ignore[reportArgumentType]  (SDK typing quirk)
        except Exception as error:  # the SDK raises when the run fails
            raise dg.Failure(
                description=f"Databricks run failed: {error}",
                metadata={"run_url": dg.MetadataValue.url(run.run_page_url or "")},
            ) from error

        state = finished.state.result_state if finished.state else None
        return {
            "run_url": dg.MetadataValue.url(run.run_page_url or ""),
            "result": str(state.value if state else "unknown"),
        }


def databricks_resource() -> DatabricksResource:
    # Branch can be overridden for testing a feature branch: PIPELINE_BRANCH=stage-x
    return DatabricksResource(branch=os.getenv("PIPELINE_BRANCH", "main"))
