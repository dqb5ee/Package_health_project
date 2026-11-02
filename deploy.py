"""Register the monthly Prefect deployment of the package health flow (extended item).

Run once, after creating the Prefect Secret block `dqb5ee-pat`:

    pipenv run python deploy.py

The work pool's jobs clone this repo from GitHub at run time and run
main.py:package_health_flow. The Secret block is both the clone credential
(the repo is private) and the flow's GitHub API token (no GH_PAT is set there).

The pool's image (ghcr.io/uvads/prefect-k8s-worker:3.9.0-python3.12) already
provides the pipeline's packages, and its file system is read-only, so the job
installs nothing: a first attempt that pip-installed the Pipfile's pins found
148 of 149 already satisfied and failed replacing dbt on the read-only image.
"""

from prefect.blocks.system import Secret
from prefect.runner.storage import GitRepository
from prefect.schedules import Cron

from main import SECRET_BLOCK, package_health_flow

GIT_URL = "https://github.com/dqb5ee/ds3022_dp2.git"
WORK_POOL = "uvasds-k8s-pool"
DEPLOYMENT_NAME = "dqb5ee-deployment"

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
        },
    )
