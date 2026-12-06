from dagster import Definitions, job, op


@op
def hello() -> str:
    return "hi"


@job
def hello_job() -> None:
    hello()


defs = Definitions(jobs=[hello_job])
