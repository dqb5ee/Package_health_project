"""Register the monthly Prefect deployment of the package health flow (extended item).

Run once, after creating the Prefect Secret block `dqb5ee-pat`:

    pipenv run python deploy.py

The work pool's jobs clone this repo from GitHub at run time and run
main.py:package_health_flow. The Secret block is both the clone credential
(the repo is private) and the flow's GitHub API token (no GH_PAT is set there).
"""

import tomllib
from pathlib import Path

from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository
from prefect.schedules import Cron

from main import SECRET_BLOCK, package_health_flow

GIT_URL = "https://github.com/dqb5ee/ds3022_dp2.git"
WORK_POOL = "uvasds-k8s-pool"
DEPLOYMENT_NAME = "dqb5ee-deployment"


def pipeline_packages() -> str:
    """Pinned packages from the Pipfile, minus prefect (the pool's image has 3.9.0)."""
    pipfile = tomllib.loads((Path(__file__).parent / "Pipfile").read_text())
    return " ".join(
        f"{name}{version}" for name, version in pipfile["packages"].items() if name != "prefect"
    )


if __name__ == "__main__":
    # Midnight Eastern on the 28th of every month
    package_health_flow.from_source(
        source=GitRepository(
            url=GIT_URL,
            branch="main",
            # Pass the block itself, not .get(): the deployment stores only a
            # reference, so the token is never written into its configuration
            credentials={"access_token": Secret.load(SECRET_BLOCK)},
        ),
        entrypoint="main.py:package_health_flow",
    ).deploy(
        name=DEPLOYMENT_NAME,
        work_pool_name=WORK_POOL,
        schedule=Cron("0 0 28 * *", timezone="America/New_York"),
        job_variables={
            "cpu_request": "2",
            "cpu_limit": "2",
            "memory_request": "2Gi",
            "memory_limit": "4Gi",
            # The pool's image has Prefect but not the pipeline's other packages;
            # the Prefect image entrypoint pip-installs these when the job starts
            "env": {"EXTRA_PIP_PACKAGES": pipeline_packages()},
        },
    )
