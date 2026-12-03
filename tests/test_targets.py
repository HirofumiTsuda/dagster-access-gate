import pytest

from dagster_access_gate.analysis import Analysis, analyze
from dagster_access_gate.targets import extract


def targets_of(
    query: str, variables: object = None, operation_name: object = None
) -> tuple[str, ...]:
    result = analyze(query, operation_name)
    assert isinstance(result, Analysis), result
    assert len(result.mutations) == 1, result.mutations
    return extract(result.mutations[0], variables).targets


def detail_of(query: str, variables: object = None) -> str | None:
    result = analyze(query, None)
    assert isinstance(result, Analysis), result
    return extract(result.mutations[0], variables).detail


JOB = {
    "selector": {
        "jobName": "daily",
        "repositoryName": "etl",
        "repositoryLocationName": "prod",
    }
}


def test_a_run_id_written_in_the_query_is_a_target() -> None:
    assert targets_of('mutation { terminateRun(runId: "abc") { __typename } }') == (
        "run:abc",
    )


def test_a_run_id_given_in_the_variables_is_a_target() -> None:
    query = "mutation Stop($id: String!) { terminateRun(runId: $id) { __typename } }"

    assert targets_of(query, {"id": "abc"}) == ("run:abc",)


def test_the_default_of_a_variable_is_used_when_the_variables_do_not_give_it() -> None:
    query = 'mutation Stop($id: String = "fallback") { terminateRun(runId: $id) { __typename } }'

    assert targets_of(query, {}) == ("run:fallback",)
    assert targets_of(query, None) == ("run:fallback",)
    assert targets_of(query, {"id": "given"}) == ("run:given",)


def test_a_variable_that_nothing_gives_is_no_target() -> None:
    query = "mutation Stop($id: String) { terminateRun(runId: $id) { __typename } }"

    assert targets_of(query, {}) == ()
    assert targets_of(query, {"id": None}) == ()


@pytest.mark.parametrize(
    "variables",
    [[1, 2], "text", 5, None, {"id": 5}, {"id": ["a"]}, {"id": {"a": 1}}, {"id": True}],
)
def test_a_value_that_is_not_a_string_is_no_target(variables: object) -> None:
    query = "mutation Stop($id: String) { terminateRun(runId: $id) { __typename } }"

    assert targets_of(query, variables) == ()


def test_several_run_ids_in_a_list_are_one_target_each_in_order() -> None:
    assert targets_of(
        'mutation { terminateRuns(runIds: ["a", "b", "c"]) { __typename } }'
    ) == ("run:a", "run:b", "run:c")


def test_a_list_of_run_ids_can_come_from_the_variables_or_mix_both() -> None:
    query = "mutation T($ids: [String!], $one: String) { terminateRuns(runIds: $ids) { __typename } }"
    mixed = 'mutation T($x: String) { terminateRuns(runIds: [$x, "b"]) { __typename } }'

    assert targets_of(query, {"ids": ["a", "b"]}) == ("run:a", "run:b")
    assert targets_of(mixed, {"x": "a"}) == ("run:a", "run:b")


def test_entries_of_a_list_that_are_not_strings_are_skipped() -> None:
    assert targets_of(
        "mutation T($ids: [String]) { terminateRuns(runIds: $ids) { __typename } }",
        {"ids": ["a", 5, None, "b"]},
    ) == (
        "run:a",
        "run:b",
    )


def test_a_job_is_location_repository_and_name_from_an_object_in_the_variables() -> (
    None
):
    query = "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }"

    assert targets_of(query, {"p": JOB}) == ("job:prod/etl/daily",)


def test_a_job_written_inline_in_the_query() -> None:
    query = 'mutation { launchRun(executionParams: {selector: {jobName: "daily", repositoryName: "etl", repositoryLocationName: "prod"}}) { __typename } }'

    assert targets_of(query) == ("job:prod/etl/daily",)


def test_a_job_with_a_variable_inside_an_inline_object() -> None:
    query = 'mutation L($j: String) { launchRun(executionParams: {selector: {jobName: $j, repositoryName: "etl", repositoryLocationName: "prod"}}) { __typename } }'

    assert targets_of(query, {"j": "daily"}) == ("job:prod/etl/daily",)


def test_the_old_name_pipeline_name_is_used_when_there_is_no_job_name() -> None:
    selector = {
        "selector": {
            "pipelineName": "legacy",
            "repositoryName": "etl",
            "repositoryLocationName": "prod",
        }
    }
    query = "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }"

    assert targets_of(query, {"p": selector}) == ("job:prod/etl/legacy",)


def test_a_job_with_a_part_missing_is_no_target() -> None:
    query = "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }"

    assert targets_of(query, {"p": {"selector": {"jobName": "daily"}}}) == ()


@pytest.mark.parametrize("name", ["launchRun", "launchPipelineExecution"])
def test_every_launch_mutation_names_its_job(name: str) -> None:
    query = f"mutation L($p: ExecutionParams!) {{ {name}(executionParams: $p) {{ __typename }} }}"

    assert targets_of(query, {"p": JOB}) == ("job:prod/etl/daily",)


def test_a_reexecution_names_its_job_and_the_run_it_repeats() -> None:
    query = "mutation R($p: ExecutionParams!, $r: ReexecutionParams!) { launchRunReexecution(executionParams: $p, reexecutionParams: $r) { __typename } }"

    assert targets_of(query, {"p": JOB, "r": {"parentRunId": "old"}}) == (
        "job:prod/etl/daily",
        "run:old",
    )


def test_a_launch_of_assets_names_each_asset_key_joined_by_slashes() -> None:
    params = {
        "selector": JOB["selector"]
        | {
            "assetSelection": [
                {"path": ["raw", "orders"]},
                {"path": ["marts", "sales"]},
            ]
        }
    }
    query = "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }"

    assert targets_of(query, {"p": params}) == (
        "job:prod/etl/daily",
        "asset:raw/orders",
        "asset:marts/sales",
    )


def test_launching_several_runs_names_the_job_of_each() -> None:
    other = {
        "selector": {
            "jobName": "hourly",
            "repositoryName": "etl",
            "repositoryLocationName": "prod",
        }
    }
    query = "mutation L($l: [ExecutionParams!]!) { launchMultipleRuns(executionParamsList: $l) { __typename } }"

    assert targets_of(query, {"l": [JOB, other]}) == (
        "job:prod/etl/daily",
        "job:prod/etl/hourly",
    )


def test_a_backfill_names_its_partition_set_and_its_assets() -> None:
    params = {
        "selector": {
            "partitionSetName": "daily_partitions",
            "repositorySelector": {
                "repositoryName": "etl",
                "repositoryLocationName": "prod",
            },
        },
        "partitionsByAssets": [{"assetKey": {"path": ["raw", "orders"]}}],
        "assetSelection": [{"path": ["marts", "sales"]}],
    }
    query = "mutation B($p: LaunchBackfillParams!) { launchPartitionBackfill(backfillParams: $p) { __typename } }"

    assert targets_of(query, {"p": params}) == (
        "partition_set:prod/etl/daily_partitions",
        "asset:raw/orders",
        "asset:marts/sales",
    )


@pytest.mark.parametrize("name", ["cancelPartitionBackfill", "resumePartitionBackfill"])
def test_stopping_or_resuming_a_backfill_names_it(name: str) -> None:
    assert targets_of(f'mutation {{ {name}(backfillId: "bf1") {{ __typename }} }}') == (
        "backfill:bf1",
    )


@pytest.mark.parametrize(
    "name",
    [
        "deleteRun",
        "deletePipelineRun",
        "terminatePipelineExecution",
        "freeConcurrencySlotsForRun",
    ],
)
def test_the_mutations_with_a_run_id_name_the_run(name: str) -> None:
    assert targets_of(f'mutation {{ {name}(runId: "abc") {{ __typename }} }}') == (
        "run:abc",
    )


@pytest.mark.parametrize(
    ("name", "argument"),
    [
        ("startSchedule", "scheduleSelector"),
        ("resetSchedule", "scheduleSelector"),
        ("scheduleDryRun", "selectorData"),
    ],
)
def test_the_schedule_mutations_name_the_schedule(name: str, argument: str) -> None:
    selector = {
        "repositoryLocationName": "prod",
        "repositoryName": "etl",
        "scheduleName": "nightly",
    }
    query = f"mutation S($s: ScheduleSelector!) {{ {name}({argument}: $s) {{ __typename }} }}"

    assert targets_of(query, {"s": selector}) == ("schedule:prod/etl/nightly",)


@pytest.mark.parametrize(
    ("name", "argument"),
    [
        ("startSensor", "sensorSelector"),
        ("resetSensor", "sensorSelector"),
        ("setSensorCursor", "sensorSelector"),
        ("sensorDryRun", "selectorData"),
    ],
)
def test_the_sensor_mutations_name_the_sensor(name: str, argument: str) -> None:
    selector = {
        "repositoryLocationName": "prod",
        "repositoryName": "etl",
        "sensorName": "on_file",
    }
    query = (
        f"mutation S($s: SensorSelector!) {{ {name}({argument}: $s) {{ __typename }} }}"
    )

    assert targets_of(query, {"s": selector}) == ("sensor:prod/etl/on_file",)


def test_stopping_a_schedule_names_the_id_it_was_given_because_it_has_no_name() -> None:
    assert targets_of(
        'mutation { stopRunningSchedule(id: "sch-1") { __typename } }'
    ) == ("schedule_id:sch-1",)
    assert targets_of(
        'mutation { stopRunningSchedule(scheduleOriginId: "origin-1") { __typename } }'
    ) == ("schedule_id:origin-1",)


def test_stopping_a_sensor_names_the_id_it_was_given_because_it_has_no_name() -> None:
    assert targets_of('mutation { stopSensor(id: "sen-1") { __typename } }') == (
        "sensor_id:sen-1",
    )
    assert targets_of(
        'mutation { stopSensor(jobOriginId: "origin-2") { __typename } }'
    ) == ("sensor_id:origin-2",)


def test_the_first_id_that_was_given_is_the_one_named() -> None:
    assert targets_of(
        'mutation { stopSensor(id: "first", jobOriginId: "second") { __typename } }'
    ) == ("sensor_id:first",)


def test_assets_that_are_wiped_are_named_by_their_key() -> None:
    query = "mutation W($r: [AssetPartitions!]!) { wipeAssets(assetPartitionRanges: $r) { __typename } }"
    ranges = [
        {"assetKey": {"path": ["raw", "orders"]}},
        {"assetKey": {"path": ["raw", "users"]}},
    ]

    assert targets_of(query, {"r": ranges}) == ("asset:raw/orders", "asset:raw/users")


@pytest.mark.parametrize(
    "name", ["reportRunlessAssetEvents", "reportAssetCheckEvaluations"]
)
def test_a_report_of_an_asset_event_names_the_asset(name: str) -> None:
    query = f"mutation R($e: JSON) {{ {name}(eventParams: $e) {{ __typename }} }}"

    assert targets_of(query, {"e": {"assetKey": {"path": ["raw", "orders"]}}}) == (
        "asset:raw/orders",
    )


def test_a_dynamic_partition_is_named_by_its_definition_and_key() -> None:
    query = 'mutation { addDynamicPartition(partitionsDefName: "colors", partitionKey: "red") { __typename } }'

    assert targets_of(query) == ("partition:colors/red",)


def test_deleting_dynamic_partitions_names_each_key_with_the_definition_from_the_root() -> (
    None
):
    query = 'mutation { deleteDynamicPartitions(partitionsDefName: "colors", partitionKeys: ["red", "blue"]) { __typename } }'

    assert targets_of(query) == ("partition:colors/red", "partition:colors/blue")


@pytest.mark.parametrize(
    "name", ["reloadRepositoryLocation", "shutdownRepositoryLocation"]
)
def test_reloading_or_shutting_down_a_location_names_it(name: str) -> None:
    assert targets_of(
        f'mutation {{ {name}(repositoryLocationName: "prod") {{ __typename }} }}'
    ) == ("location:prod",)


def test_a_concurrency_limit_names_its_key_and_the_new_limit_is_the_detail() -> None:
    query = 'mutation { setConcurrencyLimit(concurrencyKey: "db", limit: 5) { __typename } }'

    assert targets_of(query) == ("concurrency:db",)
    assert detail_of(query) == "limit=5"


def test_deleting_a_concurrency_limit_names_its_key() -> None:
    assert targets_of('mutation { deleteConcurrencyLimit(concurrencyKey: "db") }') == (
        "concurrency:db",
    )


@pytest.mark.parametrize(
    ("value", "written"), [("true", "paused=true"), ("false", "paused=false")]
)
def test_pausing_auto_materialize_is_a_detail_and_not_a_target(
    value: str, written: str
) -> None:
    query = f"mutation {{ setAutoMaterializePaused(paused: {value}) }}"

    assert targets_of(query) == ()
    assert detail_of(query) == written


def test_the_paused_value_can_come_from_the_variables() -> None:
    query = "mutation P($p: Boolean!) { setAutoMaterializePaused(paused: $p) }"

    assert detail_of(query, {"p": True}) == "paused=true"
    assert detail_of(query, {"p": False}) == "paused=false"


def test_a_component_is_named_by_its_location_and_id() -> None:
    query = 'mutation { setAppManagedComponent(locationName: "prod", componentId: "c1", componentType: "t", attributes: "{}") { __typename } }'

    assert targets_of(query) == ("component:prod/c1",)


def test_a_mutation_with_nothing_to_name_has_no_target_and_no_detail() -> None:
    assert targets_of("mutation { reloadWorkspace { __typename } }") == ()
    assert detail_of("mutation { reloadWorkspace { __typename } }") is None


def test_a_mutation_that_the_table_does_not_know_has_no_target() -> None:
    assert (
        targets_of('mutation { aBrandNewMutation(runId: "abc") { __typename } }') == ()
    )


def test_the_run_config_is_never_read_into_a_target_or_a_detail() -> None:
    config = {"resources": {"db": {"config": {"password": "hunter2"}}}}
    params = JOB | {
        "runConfigData": config,
        "executionMetadata": {"tags": [{"key": "who", "value": "hunter2"}]},
    }
    query = "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }"

    found = targets_of(query, {"p": params})

    assert found == ("job:prod/etl/daily",)
    assert "hunter2" not in repr(found)
    assert detail_of(query, {"p": params}) is None


def test_only_the_listed_keys_are_read_from_the_variables() -> None:
    query = "mutation Stop($id: String!) { terminateRun(runId: $id) { __typename } }"

    assert targets_of(
        query, {"id": "abc", "secret": "hunter2", "password": "hunter2"}
    ) == ("run:abc",)


def test_the_alias_does_not_change_the_target() -> None:
    assert targets_of(
        'mutation { halt: terminateRun(runId: "abc") { __typename } }'
    ) == ("run:abc",)


def test_the_mutation_that_is_extracted_is_the_one_of_its_own_field() -> None:
    result = analyze(
        'mutation { a: terminateRun(runId: "1") { __typename } b: deleteRun(runId: "2") { __typename } }',
        None,
    )
    assert isinstance(result, Analysis)

    found = [extract(field, None).targets for field in result.mutations]

    assert found == [("run:1",), ("run:2",)]


def test_a_variable_defined_by_one_operation_is_read_with_that_operations_default() -> (
    None
):
    query = 'mutation A($i: String = "from-a") { terminateRun(runId: $i) { __typename } } mutation B($i: String = "from-b") { deleteRun(runId: $i) { __typename } }'
    result = analyze(query, None)
    assert isinstance(result, Analysis)

    assert [extract(f, None).targets for f in result.mutations] == [
        ("run:from-a",),
        ("run:from-b",),
    ]


def test_a_single_value_where_a_list_is_expected_counts_as_a_list_of_one() -> None:
    # GraphQL reads `runIds: "a"` as `["a"]`, in the query and in the variables.
    assert targets_of('mutation { terminateRuns(runIds: "a") { __typename } }') == (
        "run:a",
    )
    assert targets_of(
        "mutation T($ids: [String]) { terminateRuns(runIds: $ids) { __typename } }",
        {"ids": "a"},
    ) == ("run:a",)


def test_an_asset_key_given_as_a_single_string_is_a_key_of_one_part() -> None:
    query = "mutation W($r: [AssetPartitions!]!) { wipeAssets(assetPartitionRanges: $r) { __typename } }"

    assert targets_of(query, {"r": {"assetKey": {"path": "orders"}}}) == (
        "asset:orders",
    )


def test_a_list_is_not_a_run_id() -> None:
    assert (
        targets_of('mutation { terminateRun(runId: ["a", "b"]) { __typename } }') == ()
    )


def test_a_huge_list_is_cut_by_the_guard_and_not_followed_to_its_end() -> None:
    from dagster_access_gate.targets import MAX_EXTRACTED

    ids = [f"r{i}" for i in range(MAX_EXTRACTED + 5000)]
    query = "mutation T($ids: [String]) { terminateRuns(runIds: $ids) { __typename } }"

    assert len(targets_of(query, {"ids": ids})) == MAX_EXTRACTED


def test_a_huge_list_is_not_followed_past_the_guard() -> None:
    from dagster_access_gate.targets import MAX_EXTRACTED

    class Counting(list):
        visited = 0

        def __iter__(self):  # type: ignore[no-untyped-def]
            for item in super().__iter__():
                Counting.visited += 1
                yield item

    ids = Counting(f"r{i}" for i in range(MAX_EXTRACTED * 20))
    query = "mutation T($ids: [String]) { terminateRuns(runIds: $ids) { __typename } }"

    targets_of(query, {"ids": ids})

    assert Counting.visited <= MAX_EXTRACTED + 1, "the list was walked to its end"


def test_an_argument_that_no_target_reads_is_not_even_converted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dagster_access_gate import targets as targets_module

    converted: list[str] = []
    original = targets_module._value

    def counting(node, *args):  # type: ignore[no-untyped-def]
        converted.append(type(node).__name__)
        return original(node, *args)

    monkeypatch.setattr(targets_module, "_value", counting)
    query = 'mutation { terminateRun(runId: "abc", terminatePolicy: MARK_AS_CANCELED_IMMEDIATELY) { __typename } }'

    assert targets_of(query) == ("run:abc",)
    assert converted == ["StringValueNode"], (
        "only the argument that a target reads is converted"
    )


CONFIG = {
    "resources": {"db": {"config": {"password": "hunter2", "host": "db.internal"}}},
    "ops": {"a": {"config": {"n": 3}}},
}
LAUNCH_QUERY = (
    "mutation L($p: ExecutionParams!) { launchRun(executionParams: $p) { __typename } }"
)


def run_config_of(query: str, variables: object = None) -> str | None:
    result = analyze(query, None)
    assert isinstance(result, Analysis), result
    return extract(result.mutations[0], variables).run_config


def test_the_run_config_of_a_launch_is_written_as_json_when_it_is_an_object() -> None:
    import json

    written = run_config_of(LAUNCH_QUERY, {"p": JOB | {"runConfigData": CONFIG}})

    assert written is not None
    assert json.loads(written) == CONFIG


def test_a_run_config_that_was_sent_as_a_string_is_kept_as_it_is() -> None:
    yaml_text = "resources:\n  db:\n    config:\n      host: db.internal\n"

    assert (
        run_config_of(LAUNCH_QUERY, {"p": JOB | {"runConfigData": yaml_text}})
        == yaml_text
    )


def test_a_run_config_written_inline_in_the_query_is_read_too() -> None:
    import json

    query = 'mutation { launchRun(executionParams: {selector: {jobName: "j", repositoryName: "r", repositoryLocationName: "l"}, runConfigData: {ops: {a: {config: {n: 3}}}}}) { __typename } }'

    assert json.loads(run_config_of(query) or "null") == {
        "ops": {"a": {"config": {"n": 3}}}
    }


def test_a_launch_with_no_run_config_has_none() -> None:
    assert run_config_of(LAUNCH_QUERY, {"p": JOB}) is None
    assert run_config_of(LAUNCH_QUERY, {"p": JOB | {"runConfigData": None}}) is None


def test_the_order_of_the_keys_of_the_run_config_is_kept() -> None:
    written = run_config_of(
        LAUNCH_QUERY, {"p": JOB | {"runConfigData": {"z": 1, "a": 2, "m": 3}}}
    )

    assert written == '{"z":1,"a":2,"m":3}'


@pytest.mark.parametrize(
    "name",
    [
        "launchRun",
        "launchPipelineExecution",
        "launchRunReexecution",
        "launchPipelineReexecution",
    ],
)
def test_every_single_launch_reads_its_run_config(name: str) -> None:
    query = f"mutation L($p: ExecutionParams!) {{ {name}(executionParams: $p) {{ __typename }} }}"

    assert run_config_of(query, {"p": JOB | {"runConfigData": {"a": 1}}}) == '{"a":1}'


def test_launching_several_runs_gives_the_run_configs_in_order_with_null_for_a_run_without() -> (
    None
):
    query = "mutation L($l: [ExecutionParams!]!) { launchMultipleRuns(executionParamsList: $l) { __typename } }"

    written = run_config_of(
        query,
        {
            "l": [
                JOB | {"runConfigData": {"a": 1}},
                JOB,
                JOB | {"runConfigData": {"b": 2}},
            ]
        },
    )

    assert written == '[{"a":1},null,{"b":2}]'


def test_a_backfill_reads_its_run_config() -> None:
    query = "mutation B($p: LaunchBackfillParams!) { launchPartitionBackfill(backfillParams: $p) { __typename } }"

    assert run_config_of(query, {"p": {"runConfigData": {"a": 1}}}) == '{"a":1}'


@pytest.mark.parametrize(
    "query",
    [
        'mutation { terminateRun(runId: "abc") { __typename } }',
        'mutation { deleteRun(runId: "abc") { __typename } }',
        'mutation { startSchedule(scheduleSelector: {repositoryLocationName: "l", repositoryName: "r", scheduleName: "s"}) { __typename } }',
        "mutation { aBrandNewMutation(runConfigData: {a: 1}) { __typename } }",
    ],
)
def test_a_mutation_that_does_not_launch_has_no_run_config(query: str) -> None:
    assert run_config_of(query) is None


def test_the_run_config_is_in_its_own_field_and_in_no_target_or_detail() -> None:
    result = analyze(LAUNCH_QUERY, None)
    assert isinstance(result, Analysis)

    extracted = extract(result.mutations[0], {"p": JOB | {"runConfigData": CONFIG}})

    assert "hunter2" in (extracted.run_config or "")
    assert "hunter2" not in repr(extracted.targets) and "hunter2" not in repr(
        extracted.detail
    )


def test_a_run_config_that_is_a_number_a_boolean_or_empty_is_not_recorded_as_one() -> (
    None
):
    assert run_config_of(LAUNCH_QUERY, {"p": JOB | {"runConfigData": ""}}) is None
    assert run_config_of(LAUNCH_QUERY, {"p": JOB | {"runConfigData": {}}}) == "{}"
