# Runbook: running the demo in breeze

This runs the demo Dags in [breeze](https://github.com/apache/airflow/tree/3.4.0/dev/breeze), Airflow's development environment, on Airflow **3.4.0** with postgres and Python 3.12. If you only want to look at the Dags, `airflow standalone` (see the README) is simpler.

In the steps below, `AIRFLOW_SRC` is an Airflow source checkout at tag `3.4.0`, and `DEMO_REPO` is a clone of this repository.

## 1. Get Airflow 3.4.0 sources

```bash
git clone --branch 3.4.0 --depth 1 https://github.com/apache/airflow.git "$AIRFLOW_SRC"
```

If you already have an Airflow clone, add a worktree instead so your main checkout stays untouched:

```bash
git -C ~/path/to/airflow fetch https://github.com/apache/airflow.git tag 3.4.0 --no-tags
```

```bash
git -C ~/path/to/airflow worktree add "$AIRFLOW_SRC" 3.4.0
```

Check the version:

```bash
grep __version__ "$AIRFLOW_SRC/airflow-core/src/airflow/__init__.py"
```

Install breeze if you don't have it yet; see `dev/breeze/doc/01_installation.rst` in the checkout. In a linked worktree, breeze uses its own compose project and volumes, so it doesn't share a database with your main checkout.

## 2. Put the Dags and configuration in place

breeze mounts `$AIRFLOW_SRC/files` at `/files` and uses `/files/dags` as the Dags folder. Everything under `files/` is gitignored.

```bash
mkdir -p "$AIRFLOW_SRC/files/dags" "$AIRFLOW_SRC/files/airflow-breeze-config"
```

```bash
cp "$DEMO_REPO"/dags/demo_0*.py "$AIRFLOW_SRC/files/dags/"
```

`files/airflow-breeze-config/environment_variables.env` is loaded into the container:

```bash
DEMO_USE_REAL_LLM=1
AIRFLOW__CORE__LOAD_EXAMPLES=False
AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=10
AIRFLOW__DAG_PROCESSOR__MIN_FILE_PROCESS_INTERVAL=10
```

`files/airflow-breeze-config/init.sh` is sourced on start; use it to install the model client for `demo_03`:

```bash
python -c "import pydantic_ai.models.anthropic" 2>/dev/null || uv pip install --system --quiet "pydantic-ai-slim[anthropic]" "anthropic>=1.0.0"
```

## 3. Start breeze

From `$AIRFLOW_SRC`:

```bash
breeze start-airflow --backend postgres --python 3.12
```

The first start builds the CI image and can take a while. The UI is at http://localhost:28080 (`admin` / `admin`). Make sure nothing else is listening on port 28080 first.

If breeze's UI asset step fails, compile the assets with `prek run --stage manual compile-ui-assets compile-common-ai-provider-assets --all-files` and start again with `--skip-assets-compilation`.

Check the version, then check that the Dags parse. The second command should print `No data found`:

```bash
curl -s http://localhost:28080/api/v2/version
```

```bash
docker exec "$(docker ps --format '{{.Names}}' | grep 'airflow-run' | head -1)" airflow dags list-import-errors
```

## 4. Model connection for `demo_03`

Store the key as the `pydanticai_default` connection. The script below reads it from a hidden prompt, so it never ends up in shell history or a file:

```bash
read -rsp "Anthropic API key: " ANTHROPIC_KEY; echo; export ANTHROPIC_KEY
docker exec -e ANTHROPIC_KEY "$(docker ps --format '{{.Names}}' | grep 'airflow-run' | head -1)" bash -c \
  'airflow connections add pydanticai_default --conn-type pydanticai --conn-password "$ANTHROPIC_KEY" --conn-extra "{\"model\": \"anthropic:claude-sonnet-5\"}" >/dev/null && echo stored'
unset ANTHROPIC_KEY
```

The connection lives in breeze's postgres volume, so it survives restarts.

No key or no network? Set `DEMO_USE_REAL_LLM=0` in `environment_variables.env` and restart breeze. `demo_03` then uses canned drafts.

## 5. Trigger the Dags

Use the Trigger button in the UI, or the REST API:

```bash
TOKEN=$(curl -s -X POST http://localhost:28080/auth/token -H 'Content-Type: application/json' \
  -d '{"username":"admin","password":"admin"}' | python3 -c 'import sys,json; print(json.load(sys.stdin)["access_token"])')
for d in demo_01_refine_estimate demo_02a_fixed_count demo_02b_never_converges demo_03_llm_review_loop demo_04_paginate_api; do
  curl -s -X PATCH "http://localhost:28080/api/v2/dags/$d" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"is_paused": false}' >/dev/null
  curl -s -X POST "http://localhost:28080/api/v2/dags/$d/dagRuns" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"logical_date": null}' >/dev/null && echo "triggered $d"
done
```

### Driving `demo_03`

Respond in the UI. Either open Graph, click `review`, and pick the person-icon (Required Action) tab, or go to Browse → Required Actions. For example:

1. Iteration 1: feedback "Mention max_iterations and that the Dag stays acyclic", then **Request changes**.
2. Iteration 2: feedback "Shorter, and add a one-line code example", then **Request changes**.
3. Iteration 3: **Approve**.

Then show the `draft_and_review` group's **Iterations** tab, and the `publish` log. Press `w` in the log view to wrap long lines.

### Where to look in the UI

Replace `<dag>`, `<run>`, `<group>` and `<gate>` in these URL paths:

- a loop group's iterations: `/dags/<dag>/runs/<run>/tasks/group/<group>/iterations`
- one iteration's task instances: `/dags/<dag>/runs/<run>/tasks/group/<group>?loop_id=<group>&iteration=2`
- the gate task of iteration N: `/dags/<dag>/runs/<run>/tasks/<group>.<gate>?loop_id=<group>&iteration=N`

Clearing: open `refine.improve` at iteration 2 → Clear (shift+c) → keep **Later iterations** selected → Confirm. The cleared iteration and every later one run again.

`demo_01` finishes in about a second per iteration. To show it mid-run (the graph badge reads `refine 3/10`), temporarily add `time.sleep(5)` at the top of `improve` in your local copy, plus `import time`.

## 6. Reset between rehearsals

Delete every run of the demo Dags (their task instances, XComs and review rows go with them):

```bash
for d in demo_01_refine_estimate demo_02a_fixed_count demo_02b_never_converges demo_03_llm_review_loop demo_04_paginate_api; do
  for r in $(curl -s "http://localhost:28080/api/v2/dags/$d/dagRuns?limit=100" -H "Authorization: Bearer $TOKEN" \
      | python3 -c 'import sys,json,urllib.parse; [print(urllib.parse.quote(x["dag_run_id"], safe="")) for x in json.load(sys.stdin)["dag_runs"]]'); do
    curl -s -X DELETE "http://localhost:28080/api/v2/dags/$d/dagRuns/$r" -H "Authorization: Bearer $TOKEN" && echo "deleted $d $r"
  done
done
```

(`TOKEN` comes from step 5.)

## 7. Stop

Press `q` in the breeze terminal.
