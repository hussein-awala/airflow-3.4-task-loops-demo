# Airflow 3.4 Task Loops demo

Demo Dags for **Task Loops** ([AIP-111](https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/440303747/AIP-111+Task+Loops)), introduced in Apache Airflow 3.4.0. Call `.loop()` on a task group to repeat it until a condition is met, with a required `max_iterations` cap. The Dag stays acyclic: Airflow only creates the next iteration after the current iteration's gate decides to continue.

## The Dags

| File | Dag id(s) | What it shows |
|---|---|---|
| [`dags/demo_01_refine_estimate.py`](dags/demo_01_refine_estimate.py) | `demo_01_refine_estimate` | The basics: `max_iterations`, `until`, `loop.index` / `loop.previous`, `LoopDecision` with a reason, and reading every iteration's result outside the loop |
| [`dags/demo_02_fixed_and_failure.py`](dags/demo_02_fixed_and_failure.py) | `demo_02a_fixed_count`, `demo_02b_never_converges` | A fixed-count loop (no `until`, runs exactly `max_iterations` times), and a loop that never meets its condition: the final gate fails and downstream tasks are `upstream_failed` |
| [`dags/demo_03_llm_review_loop.py`](dags/demo_03_llm_review_loop.py) | `demo_03_llm_review_loop` | AI + human in the loop: `@task.llm` drafts an announcement, a `HITLOperator` collects a review, and the loop repeats with the reviewer's feedback until they approve |
| [`dags/demo_04_paginate_api.py`](dags/demo_04_paginate_api.py) | `demo_04_paginate_api` | Loops outside AI: walk a paginated API until there is no next cursor, with a mapped task (`.expand()`) per record inside each iteration |

`demo_03` is adapted from Airflow's [`example_llm_review_loop.py`](https://github.com/apache/airflow/blob/3.4.0/providers/common/ai/src/airflow/providers/common/ai/example_dags/example_llm_review_loop.py) (Apache-2.0).

### Screenshots (Airflow 3.4.0 UI)

`demo_01`: the loop group's **Iterations** tab, with each iteration's decision reason:

![demo_01 iterations](docs/screenshots/02_refine_iterations.png)

`demo_03`: iteration 2 is waiting for review; the model's draft and the reviewer's feedback are in the form:

![demo_03 review form](docs/screenshots/08_review_form.png)

`demo_03` after approval: two rounds of requested changes, then approved:

![demo_03 iterations](docs/screenshots/10_review_iterations.png)

`demo_04`: five pages, each iteration's decision shows the next cursor:

![demo_04 iterations](docs/screenshots/13_paginate_iterations.png)

## Requirements

- Apache Airflow **3.4.0**
- `apache-airflow-providers-standard` (for `HITLOperator`, used by `demo_03`)
- `apache-airflow-providers-common-ai` with `pydantic-ai-slim[anthropic]` (for `@task.llm`, used by `demo_03`)

Install with the 3.4.0 constraints for your Python version (3.12 shown):

```bash
pip install "apache-airflow==3.4.0" apache-airflow-providers-standard apache-airflow-providers-common-ai "pydantic-ai-slim[anthropic]" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"
```

## Running the demo

### Option A: `airflow standalone`

```bash
export AIRFLOW_HOME=~/airflow-loops-demo
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

Open http://localhost:8080 and log in with the credentials `airflow standalone` prints. Then unpause and trigger the `demo_*` Dags.

### Option B: breeze (from an Airflow source checkout)

See [docs/RUNBOOK.md](docs/RUNBOOK.md) for a step-by-step guide. It covers starting breeze from a 3.4.0 checkout, configuring the model connection, triggering the Dags, driving the human review in the UI, and resetting between rehearsals.

## Model connection for `demo_03`

`demo_03` calls the model through the `pydanticai_default` connection. Set it as an environment variable, with your own key in place of the placeholder:

```bash
export AIRFLOW_CONN_PYDANTICAI_DEFAULT='{"conn_type": "pydanticai", "password": "<your-anthropic-api-key>", "extra": {"model": "anthropic:claude-sonnet-5"}}'
```

Or create it in the UI under Admin → Connections: type `pydanticai`, password = your key, extra `{"model": "anthropic:claude-sonnet-5"}`.

**No key or no network?** Set `DEMO_USE_REAL_LLM=0` in the environment of the Airflow processes. `demo_03` then swaps the model call for canned drafts and everything else (the review form, the loop, the decisions) works the same.

Respond to the reviews in the UI: open the waiting `review` task, or go to Browse → Required Actions. Request changes with feedback to start another iteration, or Approve to stop the loop.

## Tests

`tests/test_dags_parse.py` loads `dags/` into a `DagBag` and checks that it has no import errors and contains the five expected Dags:

```bash
pip install pytest
pytest
```

CI runs the same test on Airflow 3.4.0 (see [`.github/workflows/ci.yml`](.github/workflows/ci.yml)).

## Learn more

- [Task Loops documentation (Airflow 3.4.0)](https://airflow.apache.org/docs/apache-airflow/3.4.0/authoring-and-scheduling/loops.html)
- [AIP-111: Task Loops](https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/440303747/AIP-111+Task+Loops)
- [AIP-113: Dynamic Task Groups](https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/440304823/AIP-113+Dynamic+Task+Groups)

A screen recording of the `demo_03` review loop is not kept in git. It can be attached to a GitHub release if needed.

## License

[Apache License 2.0](LICENSE).
