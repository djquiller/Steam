from contextlib import ExitStack

import pytest

from backend.common.bootstrap import Runtime, environment


_runtime = pytest.StashKey[Runtime]()


def pytest_configure(config):
    stack = ExitStack()
    config.add_cleanup(stack.close)
    runtime = stack.enter_context(environment(testing=True))
    config.stash[_runtime] = runtime
    config.option.basetemp = str(runtime.temp / "pytest")


@pytest.fixture(scope="session")
def runtime(pytestconfig):
    return pytestconfig.stash[_runtime]


@pytest.fixture(scope="session")
def spark(runtime):
    with runtime.spark() as session:
        yield session


@pytest.fixture(scope="session")
def pipeline(spark, tmp_path_factory):
    from backend.pipeline.sample_replay import run_sample

    data = tmp_path_factory.mktemp("sample")
    return run_sample(spark, data)
