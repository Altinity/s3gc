from argparse import ArgumentError
import os
import re
import subprocess
import sys
import types
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]


class QueryResult:
    def __init__(self, value):
        self.result_rows = [(value,)]


class FakeStream:
    def __init__(self, blocks):
        self.blocks = blocks

    def __enter__(self):
        return iter(self.blocks)

    def __exit__(self, *args):
        return False


class FakeCH:
    def __init__(self, cluster="cluster", replicas=2, blocks=()):
        self.cluster = cluster
        self.replicas = replicas
        self.blocks = blocks
        self.inserts = []
        self.stream_query = ""

    def query(self, query):
        if "getMacro" in query:
            return QueryResult(self.cluster)
        if "clusterAllReplicas" in query and "system.one" in query:
            return QueryResult(self.replicas)
        raise AssertionError(query)

    def command(self, query):
        if "COUNT(1)" in query:
            return 1
        raise AssertionError(query)

    def query_row_block_stream(self, query):
        self.stream_query = query
        return FakeStream(self.blocks)

    def insert(self, table, rows, column_names):
        self.inserts.append((table, rows, column_names))


class DeleteError:
    def __init__(self, name):
        self.name = name


class FailingMinio:
    def remove_objects(self, bucket, objects):
        return iter([DeleteError("bad-object")])


@pytest.fixture
def args_factory():
    def make_args(**overrides):
        values = {
            "clustername": "cluster",
            "expected_replicas": 2,
            "dryrun_flag": False,
            "s3diskname": "s3",
            "useafter": None,
            "useage": 24,
            "usetotal": None,
            "samples": 1,
            "deletebatchsize": 1000,
            "delete_concurrency": 1,
            "max_sample_rows": 2000000,
            "s3_delete_retries": 3,
            "order_by_objpath": False,
            "interactive_flag": False,
            "use_remove_objects": True,
            "s3bucket": "bucket",
            "s3path": "",
            "chhost": "replica-0",
            "keepdata_flag": True,
            "silent_flag": True,
            # Durable run log. run_log_enabled starts False at module level, so
            # tests that do not opt in are unaffected by these.
            "runlog_flag": True,
            "runid": "test-run",
            "dev_allow_short_useage": False,
            # S3 auth surface (static | aws | iam)
            "s3auth": "static",
            "s3profile": "",
            "s3accesskey": "",
            "s3secretkey": "",
            "s3sessiontoken": "",
            "s3region": "eu-central-1",
        }
        values.update(overrides)
        return types.SimpleNamespace(**values)

    return make_args


def test_preflight_rejects_wrong_cluster(s3gc_module, args_factory, monkeypatch):
    namespace = s3gc_module["preflight_cluster"].__globals__
    monkeypatch.setitem(namespace, "args", args_factory(clustername="expected"))
    monkeypatch.setitem(namespace, "ch_client", FakeCH(cluster="actual"))

    with pytest.raises(RuntimeError, match="cluster preflight failed"):
        s3gc_module["preflight_cluster"]()


def test_batch_errors_checkpoint_only_confirmed_deletes(
    s3gc_module, args_factory, monkeypatch
):
    namespace = s3gc_module["do_use"].__globals__
    client = FakeCH(blocks=[[("good-object", 10, "time"), ("bad-object", 20, "time")]])
    monkeypatch.setitem(namespace, "args", args_factory())
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "ch_writer", client)
    monkeypatch.setitem(namespace, "minio_client", FailingMinio())

    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert client.inserts == [
        (
            "`s3objects_for_s3`",
            [["good-object", 10, "time", False]],
            ["objpath", "size", "last_modified", "active"],
        )
    ]


def test_delete_batches_are_checkpointed_independently(
    s3gc_module, args_factory, monkeypatch
):
    namespace = s3gc_module["do_use"].__globals__
    client = FakeCH(blocks=[[("object-a", 10, "time"), ("object-b", 20, "time")]])

    class SuccessfulMinio:
        def remove_objects(self, bucket, objects):
            return iter(())

    monkeypatch.setitem(namespace, "args", args_factory(deletebatchsize=1))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "ch_writer", client)
    monkeypatch.setitem(namespace, "minio_client", SuccessfulMinio())
    s3gc_module["do_use"]()

    assert [insert[1] for insert in client.inserts] == [
        [["object-a", 10, "time", False]],
        [["object-b", 20, "time", False]],
    ]


class SessionIsLocked(RuntimeError):
    """Stand-in for ClickHouse error 373."""


class StreamingCH(FakeCH):
    """A client that rejects writes while one of its result streams is open.

    Models ClickHouse's one-query-per-session rule. clickhouse-connect gives
    each client an auto-generated session_id, and `insert()` issues its own
    `DESCRIBE TABLE` before writing — a second concurrent query on the session
    the anti-join stream is still holding.
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.streaming = False

    def query_row_block_stream(self, query):
        inner = super().query_row_block_stream(query)
        owner = self

        class Guarded:
            def __enter__(self):
                owner.streaming = True
                return inner.__enter__()

            def __exit__(self, *exc):
                owner.streaming = False
                return inner.__exit__(*exc)

        return Guarded()

    def insert(self, *args, **kwargs):
        if self.streaming:
            raise SessionIsLocked("Session is locked by a concurrent client")
        return super().insert(*args, **kwargs)


def test_tombstones_are_written_off_the_streaming_session(
    s3gc_module, args_factory, monkeypatch
):
    """Regression: the delete phase died on its first batch with SESSION_IS_LOCKED.

    Objects were already gone from S3 when the tombstone insert was rejected, so
    the deletion went unrecorded and the job could not resume cleanly. Tombstones
    must therefore be written on a client that is not holding the anti-join stream.
    """
    namespace = s3gc_module["do_use"].__globals__
    streaming = StreamingCH(blocks=[[("object-a", 10, "time")]])
    writer = FakeCH()

    class SuccessfulMinio:
        def remove_objects(self, bucket, objects):
            return iter(())

    monkeypatch.setitem(namespace, "args", args_factory())
    monkeypatch.setitem(namespace, "ch_client", streaming)
    monkeypatch.setitem(namespace, "ch_writer", writer)
    monkeypatch.setitem(namespace, "minio_client", SuccessfulMinio())

    s3gc_module["do_use"]()

    assert streaming.inserts == []
    assert [insert[1] for insert in writer.inserts] == [
        [["object-a", 10, "time", False]]
    ]


def test_connect_to_ch_builds_a_separate_writer_client(s3gc_module, monkeypatch):
    """The two clients must be distinct, or the session lock comes straight back."""
    namespace = s3gc_module["connect_to_ch"].__globals__
    built = []

    class FakeConnect:
        @staticmethod
        def get_client(**kwargs):
            client = object()
            built.append(client)
            return client

    monkeypatch.setitem(namespace, "clickhouse_connect", FakeConnect)
    monkeypatch.setitem(
        namespace,
        "args",
        types.SimpleNamespace(
            chhost="host",
            chport=8123,
            chuser="user",
            chpass="pass",
            chtimeout=60,
            s3path="path",
            s3bucket="bucket",
        ),
    )

    s3gc_module["connect_to_ch"]()

    assert len(built) == 2
    assert namespace["ch_client"] is not namespace["ch_writer"]


def test_connect_to_ch_does_not_put_password_in_log_record(
    s3gc_module, args_factory, monkeypatch, caplog
):
    namespace = s3gc_module["connect_to_ch"].__globals__
    secret = "p7"
    monkeypatch.setitem(
        namespace,
        "args",
        args_factory(
            chhost="clickhouse.example",
            chport=8123,
            chuser="s3gc",
            chpass=secret,
            chtimeout=60,
        ),
    )
    monkeypatch.setattr(namespace["clickhouse_connect"], "get_client", lambda **_kwargs: object())

    with caplog.at_level("INFO", logger=namespace["logger"].name):
        s3gc_module["connect_to_ch"]()

    assert secret not in caplog.text
    assert "Connecting to ClickHouse" in caplog.text


def test_debug_parameter_log_redacts_all_credential_values():
    secrets = ("p7", "aK2", "sK3", "tK4")
    code = """
import runpy
import sys
script = sys.argv[1]
sys.argv = [script, "--debug", "--chpass", "p7", "--s3-access-key", "aK2",
           "--s3-secret-key", "sK3", "--s3-session-token", "tK4"]
runpy.run_path(script, run_name="s3gc_test")
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(ROOT / "s3gc.py")],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "Parameters:" in result.stdout
    for secret in secrets:
        assert secret not in result.stdout


def test_listoptions_redacts_all_credential_values():
    secrets = {
        "S3GC_CHPASS": "p7",
        "S3GC_S3ACCESSKEY": "aK2",
        "S3GC_S3SECRETKEY": "sK3",
        "S3GC_S3SESSIONTOKEN": "tK4",
    }
    env = {key: value for key, value in os.environ.items() if not key.startswith("S3GC_")}
    env.update(secrets)

    result = subprocess.run(
        [sys.executable, str(ROOT / "s3gc.py"), "--listoptions"],
        capture_output=True,
        text=True,
        check=False,
        env=env,
    )

    assert result.returncode == 0, result.stderr
    assert "ENV " in result.stdout
    for name, secret in secrets.items():
        assert f"{name}=<redacted>" in result.stdout
        assert secret not in result.stdout


def test_delete_entrypoint_requires_confirmation():
    result = subprocess.run(
        ["sh", str(ROOT / "docker/kubernetes-entrypoint.sh")],
        env={
            **os.environ,
            "S3GC_PHASE": "delete",
            "S3GC_CLUSTERNAME": "cluster",
            "S3GC_EXPECTED_REPLICAS": "2",
        },
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 64
    assert "Refusing delete" in result.stderr


def _run_scan_entrypoint(tmp_path, fake_body="", **env):
    """Run the entrypoint with a fake `python` that records its flags and run id."""
    calls_path = tmp_path / "calls"
    fake_python = tmp_path / "python"
    fake_python.write_text(
        "#!/bin/sh\n"
        "printf '%s|%s\\n' \"$*\" \"${S3GC_RUNID:-}\" >> \"$CALLS_PATH\"\n" + fake_body
    )
    fake_python.chmod(0o755)
    base = {k: v for k, v in os.environ.items() if not k.startswith("S3GC_")}
    result = subprocess.run(
        ["sh", str(ROOT / "docker/kubernetes-entrypoint.sh")],
        env={
            **base,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "CALLS_PATH": str(calls_path),
            "S3GC_PHASE": "scan",
            **env,
        },
        capture_output=True, text=True, check=False,
    )
    calls = [
        line.split("|") for line in calls_path.read_text().splitlines()
    ] if calls_path.exists() else []
    return result, calls


def test_scan_entrypoint_runs_collect_then_dry_run(tmp_path):
    result, calls = _run_scan_entrypoint(tmp_path)

    assert result.returncode == 0, result.stderr
    assert [flags for flags, _ in calls] == [
        "/app/s3gc.py --collectonly --keepdata",
        "/app/s3gc.py --usecollected --dry-run",
    ]


def test_scan_entrypoint_drops_the_inventory_on_a_fresh_run(tmp_path):
    result, calls = _run_scan_entrypoint(tmp_path, S3GC_FRESH_RUN="true")

    assert result.returncode == 0, result.stderr
    assert [flags for flags, _ in calls] == [
        "/app/s3gc.py --collectonly --keepdata --drop-collecttable",
        "/app/s3gc.py --usecollected --dry-run",
    ]


def test_scan_entrypoint_stops_when_collect_fails(tmp_path):
    result, calls = _run_scan_entrypoint(
        tmp_path, fake_body="case \"$*\" in *--collectonly*) exit 42 ;; esac\n"
    )

    assert result.returncode == 42
    assert [flags for flags, _ in calls] == ["/app/s3gc.py --collectonly --keepdata"]


@pytest.mark.parametrize("token", ["DELETE_ORPHANS", "no", "false"])
def test_scan_entrypoint_refuses_any_delete_confirmation(tmp_path, token):
    """A scan Job must not be one variable away from a delete Job."""
    result, calls = _run_scan_entrypoint(tmp_path, S3GC_DELETE_CONFIRMATION=token)

    assert result.returncode == 64
    assert "Refusing scan" in result.stderr
    assert calls == []


def test_scan_entrypoint_never_passes_delete_or_dev_flags(tmp_path):
    _, calls = _run_scan_entrypoint(tmp_path, S3GC_FRESH_RUN="true")

    flags = " ".join(flags for flags, _ in calls)
    assert "--non-interactive" not in flags
    assert "--dev-allow-short-useage" not in flags
    # The only step that reads candidates is a dry-run.
    assert all("--dry-run" in f for f, _ in calls if "--usecollected" in f)


def test_scan_entrypoint_shares_a_generated_run_id(tmp_path):
    result, calls = _run_scan_entrypoint(tmp_path)

    assert result.returncode == 0, result.stderr
    run_ids = {run_id for _, run_id in calls}
    assert len(calls) == 2 and len(run_ids) == 1
    assert re.fullmatch(r"\d{8}T\d{6}Z-[0-9a-f]{8}", run_ids.pop())


def test_scan_entrypoint_keeps_a_configured_run_id(tmp_path):
    _, calls = _run_scan_entrypoint(tmp_path, S3GC_RUNID="job-7")

    assert [run_id for _, run_id in calls] == ["job-7", "job-7"]


def test_renderer_accepts_scan(tmp_path):
    result = _render(tmp_path, replacement=("PHASE=dry-run", "PHASE=scan"))

    assert result.returncode == 0, result.stderr
    assert 'value: "scan"' in result.stdout


def test_renderer_rejects_scan_with_a_delete_confirmation(tmp_path):
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    path = tmp_path / "scan.env"
    path.write_text(
        source.replace("PHASE=dry-run", "PHASE=scan").replace(
            "DELETE_CONFIRMATION=", "DELETE_CONFIRMATION=DELETE_ORPHANS"
        )
    )
    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 64
    assert "scan" in result.stderr and "DELETE_CONFIRMATION" in result.stderr


def test_renderer_keeps_the_age_floor_for_scan(tmp_path):
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    path = tmp_path / "scan.env"
    path.write_text(
        re.sub(r"(?m)^USEAGE_HOURS=.*$", "USEAGE_HOURS=1", source).replace(
            "PHASE=dry-run", "PHASE=scan"
        )
    )
    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 64
    assert "USEAGE_HOURS must be at least 24" in result.stderr


def test_dev_automation_entrypoint_runs_collect_dry_run_and_delete(tmp_path):
    calls_path = tmp_path / "calls"
    fake_python = tmp_path / "python"
    fake_python.write_text(
        "#!/bin/sh\n"
        "printf '%s\\n' \"$*\" >> \"$CALLS_PATH\"\n"
    )
    fake_python.chmod(0o755)

    result = subprocess.run(
        ["sh", str(ROOT / "docker/kubernetes-entrypoint.sh")],
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "CALLS_PATH": str(calls_path),
            "S3GC_PHASE": "dev-automation",
            "S3GC_DELETE_CONFIRMATION": "DELETE_ORPHANS",
            "S3GC_CLUSTERNAME": "cluster",
            "S3GC_EXPECTED_REPLICAS": "2",
        },
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert calls_path.read_text().splitlines() == [
        "/app/s3gc.py --collectonly --keepdata --drop-collecttable",
        "/app/s3gc.py --usecollected --dry-run --dev-allow-short-useage=true",
        "/app/s3gc.py --usecollected --keepdata --non-interactive --dev-allow-short-useage=true",
    ]


def test_dev_automation_entrypoint_stops_after_an_error(tmp_path):
    calls_path = tmp_path / "calls"
    fake_python = tmp_path / "python"
    fake_python.write_text(
        "#!/bin/sh\n"
        "printf '%s\\n' \"$*\" >> \"$CALLS_PATH\"\n"
        "case \"$*\" in *--dry-run*) exit 42 ;; esac\n"
    )
    fake_python.chmod(0o755)

    result = subprocess.run(
        ["sh", str(ROOT / "docker/kubernetes-entrypoint.sh")],
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "CALLS_PATH": str(calls_path),
            "S3GC_PHASE": "dev-automation",
            "S3GC_DELETE_CONFIRMATION": "DELETE_ORPHANS",
            "S3GC_CLUSTERNAME": "cluster",
            "S3GC_EXPECTED_REPLICAS": "2",
        },
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 42
    assert calls_path.read_text().splitlines() == [
        "/app/s3gc.py --collectonly --keepdata --drop-collecttable",
        "/app/s3gc.py --usecollected --dry-run --dev-allow-short-useage=true",
    ]


@pytest.mark.parametrize(
    ("replacement", "message"),
    [
        (("PHASE=dry-run", "PHASE=delete"), "delete requires"),
        (("PHASE=dry-run", "PHASE=dev-automation"), "dev-automation requires"),
        (("ORDER_BY_OBJPATH=false", "ORDER_BY_OBJPATH=yes"), "ORDER_BY_OBJPATH"),
    ],
)
def test_renderer_rejects_invalid_configuration(tmp_path, replacement, message):
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "invalid.env"
    config_path.write_text(source.replace(*replacement))

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 64
    assert message in result.stderr


def test_renderer_accepts_confirmed_dev_automation(tmp_path):
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "dev-automation.env"
    config_path.write_text(
        source.replace("PHASE=dry-run", "PHASE=dev-automation").replace(
            "DELETE_CONFIRMATION=", "DELETE_CONFIRMATION=DELETE_ORPHANS"
        )
    )

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert 's3gc.altinity.com/phase: "dev-automation"' in result.stdout


def test_kubernetes_default_antijoin_does_not_globally_sort(
    s3gc_module, args_factory, monkeypatch
):
    namespace = s3gc_module["do_use"].__globals__
    client = FakeCH()
    monkeypatch.setitem(namespace, "args", args_factory(dryrun_flag=True))
    monkeypatch.setitem(namespace, "ch_client", client)

    s3gc_module["do_use"]()

    assert "ORDER BY s3o.objpath" not in client.stream_query


def test_antijoin_ordering_is_an_explicit_opt_in(s3gc_module, args_factory, monkeypatch):
    namespace = s3gc_module["do_use"].__globals__
    client = FakeCH()
    monkeypatch.setitem(
        namespace, "args", args_factory(dryrun_flag=True, order_by_objpath=True)
    )
    monkeypatch.setitem(namespace, "ch_client", client)

    s3gc_module["do_use"]()

    assert "ORDER BY s3o.objpath" in client.stream_query


def test_delete_transport_failure_reconnects_once(
    s3gc_module, args_factory, monkeypatch
):
    namespace = s3gc_module["remove_objects_reconnecting"].__globals__
    attempts = []

    class TransportFailingMinio:
        def remove_objects(self, bucket, objects):
            attempts.append("failed")
            raise s3gc_module["urllib3"].exceptions.ReadTimeoutError(
                None, "https://s3.example", "timed out"
            )

    class SuccessfulMinio:
        def remove_objects(self, bucket, objects):
            attempts.append("success")
            return iter(())

    def reconnect():
        namespace["minio_client"] = SuccessfulMinio()

    monkeypatch.setitem(namespace, "args", args_factory())
    monkeypatch.setitem(namespace, "minio_client", TransportFailingMinio())
    monkeypatch.setitem(namespace, "connect_to_s3", reconnect)

    assert s3gc_module["remove_objects_reconnecting"]([("object-a", 10, "time")]) == []
    assert attempts == ["failed", "success"]


# ---------------------------------------------------------------------------
# Regression tests for defects found in production (SUP-30408).
# ---------------------------------------------------------------------------


def _load_with_env(monkeypatch, **env):
    """Load s3gc.py with the given S3GC_* environment, as a Kubernetes Job would."""
    import runpy

    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(sys, "argv", [str(Path(__file__).resolve().parents[1] / "s3gc.py")])
    return runpy.run_path(
        str(Path(__file__).resolve().parents[1] / "s3gc.py"), run_name="s3gc_test"
    )


@pytest.mark.parametrize(
    "value, expected",
    [
        ("false", False),
        ("False", False),
        ("no", False),
        ("off", False),
        ("0", False),
        ("", False),
        ("true", True),
        ("True", True),
        ("yes", True),
        ("on", True),
        ("1", True),
    ],
)
def test_coerce_bool_parses_env_spellings(s3gc_module, value, expected):
    assert s3gc_module["coerce_bool"](value) is expected


def test_coerce_bool_passes_through_real_bools_and_none(s3gc_module):
    assert s3gc_module["coerce_bool"](True) is True
    assert s3gc_module["coerce_bool"](False) is False
    assert s3gc_module["coerce_bool"](None) is False


def test_coerce_bool_rejects_nonsense(s3gc_module):
    with pytest.raises(ValueError):
        s3gc_module["coerce_bool"]("maybe")


@pytest.mark.parametrize(
    "dest, env_name",
    [
        ("s3secure_flag", "S3GC_S3SECURE_FLAG"),
        ("dryrun_flag", "S3GC_DRYRUN_FLAG"),
        ("keepdata_flag", "S3GC_KEEPDATA_FLAG"),
        ("order_by_objpath", "S3GC_ORDER_BY_OBJPATH"),
        ("verbose_flag", "S3GC_VERBOSE_FLAG"),
    ],
)
def test_boolean_env_false_is_false(monkeypatch, dest, env_name):
    """S3GC_*=false must not remain the truthy string 'false'."""
    module = _load_with_env(monkeypatch, **{env_name: "false"})
    assert getattr(module["args"], dest) is False


def test_bare_cli_flag_still_enables(monkeypatch):
    """Coercion must not break `--dryrun` used as a bare flag."""
    import runpy

    root = Path(__file__).resolve().parents[1]
    monkeypatch.setattr(sys, "argv", [str(root / "s3gc.py"), "--dryrun"])
    module = runpy.run_path(str(root / "s3gc.py"), run_name="s3gc_test")
    assert module["args"].dryrun_flag is True


def test_removed_s3useiam_cli_flag_is_rejected(monkeypatch):
    import runpy

    root = Path(__file__).resolve().parents[1]
    monkeypatch.setattr(sys, "argv", [str(root / "s3gc.py"), "--s3useiam"])
    with pytest.raises(ArgumentError, match="Unrecognized arguments: --s3useiam"):
        runpy.run_path(str(root / "s3gc.py"), run_name="s3gc_test")


def test_collect_age_filter_uses_total_seconds(s3gc_module, args_factory, monkeypatch):
    """--age 24 must keep a 30-day-old object.

    The filter used timedelta.seconds (the sub-day remainder, 0..86399), so
    computed age never exceeded 23 h and --age 24 collected nothing at all,
    leaving an empty aux table and a dry-run that reported a clean bucket.
    """
    import datetime

    namespace = s3gc_module["do_collect"].__globals__
    now = datetime.datetime.now(datetime.timezone.utc)

    class Obj:
        def __init__(self, name, age):
            self.object_name = name
            self.size = 1
            self.last_modified = now - age

    old = Obj("thirty-days-old", datetime.timedelta(days=30, hours=5))
    fresh = Obj("one-hour-old", datetime.timedelta(hours=1))

    class Minio:
        def list_objects(self, bucket, prefix, recursive, start_after):
            return iter([old, fresh])

    class CH:
        def __init__(self):
            self.rows = []

        def command(self, query):
            return None

        def insert(self, table, rows, column_names):
            self.rows.extend(rows)

    ch = CH()
    monkeypatch.setitem(
        namespace,
        "args",
        args_factory(
            age=24,
            collectbatchsize=10,
            total=None,
            collectafter="",
            s3path="",
            s3bucket="bucket",
            createdatabase_flag=False,
            drop_collecttable_flag=False,
        ),
    )
    monkeypatch.setitem(namespace, "minio_client", Minio())
    monkeypatch.setitem(namespace, "ch_client", ch)
    monkeypatch.setitem(namespace, "tname", "`aux`")

    s3gc_module["do_collect"]()

    collected = [row[0] for row in ch.rows]
    assert "thirty-days-old" in collected
    assert "one-hour-old" not in collected


def test_usecollected_without_aux_table_fails_loudly(
    s3gc_module, args_factory, monkeypatch
):
    """An absent/empty aux table used to exit 0 — indistinguishable from success.

    That is exactly what a load-balanced CHHOST produces, because the aux table
    is a node-local ReplacingMergeTree.
    """
    namespace = s3gc_module["do_use"].__globals__

    class EmptyCH(FakeCH):
        def command(self, query):
            return 0

    monkeypatch.setitem(namespace, "args", args_factory(dryrun_flag=True, chhost="replica-1"))
    monkeypatch.setitem(namespace, "ch_client", EmptyCH())
    monkeypatch.setitem(namespace, "tname", "`aux`")

    with pytest.raises(RuntimeError, match="does not exist or is empty"):
        s3gc_module["do_use"]()


def test_samples_mismatch_warns(s3gc_module, args_factory, monkeypatch, caplog):
    """--samples must match the aux table's PARTITION BY or pruning is lost."""
    namespace = s3gc_module["check_samples_match_partitioning"].__globals__

    class PartitionedCH:
        def query(self, query):
            return QueryResult("CRC32(objpath) % 4")

    monkeypatch.setitem(namespace, "args", args_factory(samples=3))
    monkeypatch.setitem(namespace, "ch_client", PartitionedCH())
    monkeypatch.setitem(namespace, "tname", "`aux`")

    with caplog.at_level("WARNING"):
        s3gc_module["check_samples_match_partitioning"]()

    assert "does not match" in caplog.text


def test_gcs_endpoint_disables_batch_delete(s3gc_module, args_factory, monkeypatch):
    """GCS has no batch DeleteObjects; remove_objects() fails there."""
    namespace = s3gc_module["connect_to_s3"].__globals__
    parsed = args_factory(
        s3ip="storage.googleapis.com",
        s3port=443,
        use_remove_objects=True,
        s3secure_flag=True,
        s3accesskey="k",
        s3secretkey="s",
        s3region="auto",
        s3sslcertfile="",
        s3_connect_timeout=15,
        s3_read_timeout=120,
        s3_retries=3,
    )
    monkeypatch.setitem(namespace, "args", parsed)
    monkeypatch.setitem(namespace, "Minio", lambda *a, **k: object())

    s3gc_module["connect_to_s3"]()

    assert parsed.use_remove_objects is False


def test_renderer_omits_empty_image_pull_secret(tmp_path):
    """A public image needs no pull secret; `- name: ""` would be meaningless."""
    config_path = tmp_path / "public.env"
    config_path.write_text((ROOT / "deploy/kubernetes/example.env").read_text())

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert "imagePullSecrets" not in result.stdout
    assert 'name: ""' not in result.stdout


def test_renderer_omits_unset_usetotal(tmp_path):
    """An empty USETOTAL must render no variable at all.

    s3gc parses S3GC_USETOTAL as an integer, so `value: ""` would fail the run
    at startup rather than mean "no limit".
    """
    config_path = tmp_path / "full.env"
    config_path.write_text((ROOT / "deploy/kubernetes/example.env").read_text())

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert "S3GC_USETOTAL" not in result.stdout


def test_renderer_keeps_configured_usetotal(tmp_path):
    """A bounded trial run must reach the container."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "bounded.env"
    config_path.write_text(source.replace("USETOTAL=", "USETOTAL=5000"))

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert "S3GC_USETOTAL" in result.stdout
    assert '"5000"' in result.stdout


@pytest.mark.parametrize("value", ["0", "-1", "all", "1.5"])
def test_renderer_rejects_invalid_usetotal(tmp_path, value):
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "bad.env"
    config_path.write_text(source.replace("USETOTAL=", f"USETOTAL={value}"))

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 64
    assert "USETOTAL must be a positive integer when set" in result.stderr


def test_renderer_accepts_an_env_file_without_usetotal(tmp_path):
    """USETOTAL is optional: pre-existing env files must keep rendering."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    without = "\n".join(
        line for line in source.splitlines() if not line.startswith("USETOTAL=")
    )
    config_path = tmp_path / "legacy.env"
    config_path.write_text(without)

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "S3GC_USETOTAL" not in result.stdout


def test_renderer_keeps_configured_image_pull_secret(tmp_path):
    """A private mirror must still be able to set one."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "private.env"
    config_path.write_text(
        source.replace("IMAGE_PULL_SECRET=", "IMAGE_PULL_SECRET=my-mirror-pull")
    )

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
    assert "imagePullSecrets:" in result.stdout
    assert "- name: \"my-mirror-pull\"" in result.stdout


# ---------------------------------------------------------------------------
# S3 authentication modes (merged from Altinity/s3gc PR #2, unified with iam).
# ---------------------------------------------------------------------------


def _resolve(s3gc_module, monkeypatch, **overrides):
    namespace = s3gc_module["resolve_s3_credentials"].__globals__
    args = types.SimpleNamespace(
        s3auth="static", s3profile="",
        s3accesskey="", s3secretkey="", s3sessiontoken="", s3region="eu-central-1",
    )
    for key, value in overrides.items():
        setattr(args, key, value)
    monkeypatch.setitem(namespace, "args", args)
    return s3gc_module["resolve_s3_credentials"]()


def test_static_mode_returns_supplied_keys(s3gc_module, monkeypatch):
    result = _resolve(s3gc_module, monkeypatch, s3accesskey="AK", s3secretkey="SK")
    assert result[0] == "AK" and result[1] == "SK"
    assert result[2] is None          # no session token
    assert result[4] == "static"


def test_static_mode_carries_session_token(s3gc_module, monkeypatch):
    result = _resolve(
        s3gc_module, monkeypatch, s3accesskey="AK", s3secretkey="SK", s3sessiontoken="TOKEN"
    )
    assert result[2] == "TOKEN"


def test_static_mode_without_keys_is_anonymous(s3gc_module, monkeypatch):
    assert _resolve(s3gc_module, monkeypatch)[4] == "anonymous"


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"s3accesskey": "AK"}, "must be specified together"),
        ({"s3secretkey": "SK"}, "must be specified together"),
        ({"s3sessiontoken": "TOKEN"}, "requires s3accesskey"),
    ],
)
def test_static_mode_rejects_incomplete_credentials(s3gc_module, monkeypatch, overrides, message):
    with pytest.raises(ValueError, match=message):
        _resolve(s3gc_module, monkeypatch, **overrides)


def test_iam_mode_defers_to_the_provider(s3gc_module, monkeypatch):
    """iam returns no keys: MinIO gets the provider so it can refresh them."""
    result = _resolve(s3gc_module, monkeypatch, s3auth="iam")
    assert result[:3] == (None, None, None)
    assert result[4] == "iam"


def test_s3profile_implies_aws_mode(s3gc_module, monkeypatch):
    calls = []
    namespace = s3gc_module["resolve_s3_credentials"].__globals__
    monkeypatch.setitem(
        namespace, "resolve_aws_s3_credentials",
        lambda: calls.append("aws") or (None, None, None, "eu-central-1", "aws"),
    )
    assert _resolve(s3gc_module, monkeypatch, s3profile="sso")[4] == "aws"
    assert calls == ["aws"]


def test_unknown_auth_mode_is_rejected(s3gc_module, monkeypatch):
    with pytest.raises(ValueError, match="s3auth must be one of"):
        _resolve(s3gc_module, monkeypatch, s3auth="magic")


@pytest.mark.parametrize(
    "overrides",
    [
        {"s3auth": "iam", "s3profile": "sso"},      # profile implies aws, conflicts with iam
    ],
)
def test_contradictory_auth_settings_error(s3gc_module, monkeypatch, overrides):
    """A contradiction must fail, not silently pick a winner and send the wrong identity."""
    with pytest.raises(ValueError, match="conflicts with"):
        _resolve(s3gc_module, monkeypatch, **overrides)


def test_aws_mode_rejects_explicit_keys(s3gc_module, monkeypatch):
    with pytest.raises(ValueError, match="cannot be combined with explicit"):
        _resolve(s3gc_module, monkeypatch, s3auth="aws", s3accesskey="AK", s3secretkey="SK")


def test_aws_mode_without_boto3_is_user_visible(s3gc_module, monkeypatch):
    """A missing optional dependency must not surface as a bare ImportError."""
    import builtins

    real_import = builtins.__import__

    def fake_import(name, *rest):
        if name == "boto3":
            raise ImportError("no boto3")
        return real_import(name, *rest)

    monkeypatch.setattr(builtins, "__import__", fake_import)
    with pytest.raises(s3gc_module["UserVisibleError"], match="boto3 is required"):
        _resolve(s3gc_module, monkeypatch, s3auth="aws")


def test_format_s3_list_error_names_the_permission(s3gc_module, args_factory, monkeypatch):
    """The listing failure must tell the operator exactly what to grant."""
    namespace = s3gc_module["format_s3_list_error"].__globals__
    monkeypatch.setitem(
        namespace, "args", args_factory(s3bucket="my-bucket", s3path="pre/fix/", s3profile="sso")
    )

    class Err:
        code = "AccessDenied"
        message = "denied"

    text = s3gc_module["format_s3_list_error"](Err())
    assert "s3:ListBucket" in text
    assert "my-bucket" in text and "pre/fix/" in text
    assert "even with --dry-run" in text
    assert "--profile sso" in text


def test_iam_mode_keeps_the_hardened_transport(s3gc_module, args_factory, monkeypatch):
    """The merge must not revert to a bare PoolManager: that hung a run for 2h19m."""
    namespace = s3gc_module["connect_to_s3"].__globals__
    captured = {}
    monkeypatch.setitem(namespace, "Minio", lambda endpoint, **kw: captured.update(kw) or object())
    monkeypatch.setitem(
        namespace, "args",
        args_factory(s3auth="iam", s3ip="s3.eu-central-1.amazonaws.com", s3port=443,
                     s3secure_flag=True, s3sslcertfile="", s3_connect_timeout=15,
                     s3_read_timeout=120, s3_retries=3),
    )
    s3gc_module["connect_to_s3"]()

    assert "credentials" in captured            # provider, not frozen keys
    assert "access_key" not in captured
    timeout = captured["http_client"].connection_pool_kw["timeout"]
    assert timeout.read_timeout == 120 and timeout.connect_timeout == 15


@pytest.mark.parametrize(
    ("replacement", "message"),
    [
        (("S3AUTH=iam", "S3AUTH=magic"), "S3AUTH must be static, aws or iam"),
        (("S3PROFILE=", "S3PROFILE=sso"), "S3PROFILE requires S3AUTH=aws"),
    ],
)
def test_renderer_validates_auth_configuration(tmp_path, replacement, message):
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "auth.env"
    config_path.write_text(source.replace(*replacement))

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 64
    assert message in result.stderr


def test_renderer_wires_auth_env_into_the_job(tmp_path):
    """PR #2's flags were unreachable from a Job until the template exposed them."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "aws.env"
    config_path.write_text(source.replace("S3AUTH=iam", "S3AUTH=aws").replace("S3PROFILE=", "S3PROFILE=sso"))

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 0
    assert 'name: S3GC_S3AUTH' in result.stdout
    assert 'value: "aws"' in result.stdout
    assert 'value: "sso"' in result.stdout


# ---------------------------------------------------------------------------
# Deletion-scope invariants.
#
# The tests above prove a candidate list is deleted, batched and checkpointed
# correctly. They cannot prove the list contains only orphans, because
# FakeCH.query_row_block_stream ignores the SQL and returns pre-canned blocks.
#
# Mutation testing confirmed the gap: turning LEFT ANTI JOIN into a plain LEFT
# JOIN, pointing disk_name at a nonexistent disk, dropping the join key,
# dropping the clusterAllReplicas fan-out, dropping the --useage window, and
# even making --dry-run delete for real ALL left the suite fully green.
#
# These tests pin the scope itself: what may be considered for deletion, and
# what must be excluded. They assert on the generated anti-join because that
# single statement is the whole safety boundary.
# ---------------------------------------------------------------------------


def _antijoin_sql(s3gc_module, args_factory, monkeypatch, **overrides):
    """Return the anti-join s3gc would stream, whitespace-normalised."""
    namespace = s3gc_module["do_use"].__globals__
    client = FakeCH()
    overrides.setdefault("dryrun_flag", True)
    monkeypatch.setitem(namespace, "args", args_factory(**overrides))
    monkeypatch.setitem(namespace, "ch_client", client)

    s3gc_module["do_use"]()

    return " ".join(client.stream_query.split())


def test_candidates_are_only_unreferenced_objects(s3gc_module, args_factory, monkeypatch):
    """The join must be LEFT ANTI: keep rows with NO match in remote_data_paths.

    A plain LEFT JOIN keeps matched rows too, so every referenced object becomes
    a deletion candidate. That is the disaster case and it must not be reachable
    by an edit that keeps the tests green.
    """
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch)

    assert "LEFT ANTI JOIN" in sql


def test_candidates_come_only_from_the_collected_inventory(
    s3gc_module, args_factory, monkeypatch
):
    """Deletion can only ever consider rows collected into the auxiliary table.

    This is what makes objects created after the collect phase safe: they are
    absent from the table, so the delete phase cannot see them at all.
    """
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch)

    assert "FROM `s3objects_for_s3` AS s3o" in sql


def test_reference_check_matches_on_object_path(s3gc_module, args_factory, monkeypatch):
    """Losing the join key makes nothing match, so every object looks orphaned."""
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch)

    assert "rdp.remote_path = s3o.objpath" in sql


@pytest.mark.parametrize("disk", ["s3", "gcs"])
def test_reference_check_is_scoped_to_the_configured_disk(
    s3gc_module, args_factory, monkeypatch, disk
):
    """A wrong disk name matches no reference at all, orphaning the whole bucket."""
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch, s3diskname=disk)

    assert f"rdp.disk_name='{disk}'" in sql


def test_cluster_cleanup_checks_every_replica(s3gc_module, args_factory, monkeypatch):
    """With a cluster configured, references must be read from ALL replicas.

    Reading only the local replica orphans blobs that another replica still
    references — the zero-copy replication disaster case.
    """
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch, clustername="prod")

    assert "clusterAllReplicas('prod', system.remote_data_paths)" in sql


def test_without_a_cluster_only_the_local_replica_is_consulted(
    s3gc_module, args_factory, monkeypatch
):
    """Documents the narrowed scope of an unclustered run.

    Deleting with no --cluster only sees one replica's references. The
    Kubernetes entrypoint requires CLUSTERNAME for the delete phase; a direct
    CLI run does not, so the narrowing is real and deliberate here.
    """
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch, clustername="")

    assert "clusterAllReplicas" not in sql
    assert "system.remote_data_paths AS rdp" in sql


def test_tombstoned_objects_are_not_reconsidered(s3gc_module, args_factory, monkeypatch):
    """active=true excludes rows already tombstoned by an earlier delete attempt."""
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch)

    assert "s3o.active=true" in sql


def test_age_guard_excludes_recently_written_objects(
    s3gc_module, args_factory, monkeypatch
):
    """--useage is the ONLY protection against deleting a part mid-write.

    ClickHouse uploads a part's blobs to S3 and registers them in
    remote_data_paths a moment later. In that window a live blob is absent from
    remote_data_paths and looks orphaned. There is no per-object re-check before
    the S3 delete, so this clause is the whole safety margin.
    """
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch, useage=24)

    assert "s3o.last_modified < now() - interval 24 hour" in sql


@pytest.mark.parametrize("hours", [0, 1, 23])
def test_useage_below_the_floor_is_refused(
    s3gc_module, args_factory, monkeypatch, hours
):
    """The age window is a floor, not a default to be talked down.

    Below 24 hours a run can delete a part between its upload to S3 and its
    registration in remote_data_paths. Refused outright rather than warned
    about, and refused before the cluster preflight or any S3 call.
    """
    namespace = s3gc_module["do_use"].__globals__
    monkeypatch.setitem(namespace, "args", args_factory(useage=hours))
    monkeypatch.setitem(namespace, "ch_client", FakeCH())

    with pytest.raises(s3gc_module["UserVisibleError"], match="below the 24 hour minimum"):
        s3gc_module["do_use"]()


@pytest.mark.parametrize("hours", [0, 1, 23])
def test_useage_below_the_floor_is_refused_for_dry_run_too(
    s3gc_module, args_factory, monkeypatch, hours
):
    """A preview wider than the delete would honour is worse than no preview."""
    namespace = s3gc_module["do_use"].__globals__
    monkeypatch.setitem(
        namespace, "args", args_factory(useage=hours, dryrun_flag=True)
    )
    monkeypatch.setitem(namespace, "ch_client", FakeCH())

    with pytest.raises(s3gc_module["UserVisibleError"], match="below the 24 hour minimum"):
        s3gc_module["do_use"]()


def test_useage_at_the_floor_is_accepted(s3gc_module, args_factory, monkeypatch):
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch, useage=24)

    assert "s3o.last_modified < now() - interval 24 hour" in sql


def test_useage_above_the_floor_is_accepted(s3gc_module, args_factory, monkeypatch):
    """The parameter stays useful upward: more caution must remain possible."""
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch, useage=168)

    assert "s3o.last_modified < now() - interval 168 hour" in sql


def test_default_useage_is_the_safe_floor(monkeypatch):
    """A bare run must not opt itself out of the guard."""
    module = _load_with_env(monkeypatch)

    assert module["args"].useage == 24
    assert module["MINIMUM_USEAGE_HOURS"] == 24


def test_dev_flag_permits_a_short_window_but_says_so(
    s3gc_module, args_factory, monkeypatch, caplog
):
    """Development automation seeds and deletes fixtures within minutes.

    The escape hatch is reachable only through the dev-automation entrypoint
    phase, and a run that uses it must be impossible to mistake for a normal
    one -- hence the warning and the durable run-log row.
    """
    namespace = s3gc_module["do_use"].__globals__
    writer = RecordingCH()
    monkeypatch.setitem(
        namespace,
        "args",
        args_factory(useage=0, dryrun_flag=True, dev_allow_short_useage=True),
    )
    monkeypatch.setitem(namespace, "ch_client", FakeCH())
    monkeypatch.setitem(namespace, "ch_writer", writer)
    monkeypatch.setitem(namespace, "run_log_enabled", True)
    monkeypatch.setitem(namespace, "run_id", "dev-run")
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")

    with caplog.at_level("WARNING", logger="s3gc_test"):
        s3gc_module["do_use"]()

    assert "dev-allow-short-useage" in caplog.text
    events = [
        (row[3], row[4])
        for table, rows, _ in writer.inserts
        if table == "`aux_log`"
        for row in rows
    ]
    assert any(
        event == "warning" and "below the 24h minimum" in message
        for event, message in events
    )


def test_dry_run_performs_no_s3_operations(s3gc_module, args_factory, monkeypatch):
    """A dry run must be incapable of touching S3, even with candidates present."""
    namespace = s3gc_module["do_use"].__globals__

    class ExplodingMinio:
        def __getattr__(self, name):
            raise AssertionError(f"dry run must not call S3: {name}")

    client = FakeCH(blocks=[[("orphan-a", 10, "time"), ("orphan-b", 20, "time")]])
    monkeypatch.setitem(namespace, "args", args_factory(dryrun_flag=True))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "minio_client", ExplodingMinio())

    s3gc_module["do_use"]()

    assert client.inserts == []


def test_delete_runs_preflight_before_touching_s3(
    s3gc_module, args_factory, monkeypatch
):
    """The cluster/replica preflight must gate the delete path, not decorate it."""
    namespace = s3gc_module["do_use"].__globals__

    class ExplodingMinio:
        def __getattr__(self, name):
            raise AssertionError(f"preflight must run before S3: {name}")

    def refuse():
        raise RuntimeError("preflight refused")

    monkeypatch.setitem(namespace, "args", args_factory(dryrun_flag=False))
    monkeypatch.setitem(namespace, "ch_client", FakeCH(blocks=[[("orphan", 1, "time")]]))
    monkeypatch.setitem(namespace, "minio_client", ExplodingMinio())
    monkeypatch.setitem(namespace, "preflight_cluster", refuse)

    with pytest.raises(RuntimeError, match="preflight refused"):
        s3gc_module["do_use"]()


def test_preflight_rejects_unexpected_replica_count(
    s3gc_module, args_factory, monkeypatch
):
    """A topology that does not match must fail closed before any deletion."""
    namespace = s3gc_module["preflight_cluster"].__globals__
    monkeypatch.setitem(namespace, "args", args_factory(expected_replicas=2))
    monkeypatch.setitem(namespace, "ch_client", FakeCH(cluster="cluster", replicas=3))

    with pytest.raises(RuntimeError, match="replica preflight failed"):
        s3gc_module["preflight_cluster"]()


def test_useafter_is_quoted_as_a_string_literal(
    s3gc_module, args_factory, monkeypatch
):
    sql = _antijoin_sql(s3gc_module, args_factory, monkeypatch, useafter="some/object")

    assert "s3o.objpath > 'some/object'" in sql


# ---------------------------------------------------------------------------
# Durable run log.
#
# Pod logs are not a record: the kubelet rotates container output and
# ttlSecondsAfterFinished deletes the Job with everything it printed. The same
# events are therefore appended to a ClickHouse table that outlives the pod.
#
# This is bookkeeping attached to an irreversible operation, so the tests below
# are mostly about what it must NOT do: never fail a run, never share the
# streaming session, never carry a credential into a table.
# ---------------------------------------------------------------------------


class RecordingCH(FakeCH):
    """A client that records DDL and TRUNCATE instead of rejecting them."""

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.commands = []

    def command(self, query):
        self.commands.append(query)
        if "COUNT(1)" in query:
            return 1
        return None


def _enable_run_log(s3gc_module, monkeypatch, writer, **arg_overrides):
    """Turn the run log on the way init_run_log() would, without a server."""
    namespace = s3gc_module["run_log"].__globals__
    monkeypatch.setitem(namespace, "ch_writer", writer)
    monkeypatch.setitem(namespace, "run_log_enabled", True)
    monkeypatch.setitem(namespace, "run_id", "test-run")
    return namespace


def test_run_log_table_is_created_beside_the_auxiliary_table(
    s3gc_module, args_factory, monkeypatch
):
    """One COLLECTTABLEPREFIX still identifies one cleanup."""
    namespace = s3gc_module["init_run_log"].__globals__
    writer = RecordingCH()
    monkeypatch.setitem(namespace, "args", args_factory())
    monkeypatch.setitem(namespace, "ch_writer", writer)
    monkeypatch.setitem(namespace, "log_tname", "`s3objects_for_s3_log`")

    s3gc_module["init_run_log"]()

    ddl = " ".join(writer.commands[0].split())
    assert "CREATE TABLE IF NOT EXISTS `s3objects_for_s3_log`" in ddl
    assert "ENGINE = MergeTree ORDER BY (run_id, event_time)" in ddl
    assert namespace["run_log_enabled"] is True


def test_run_log_uses_the_configured_run_id(s3gc_module, args_factory, monkeypatch):
    """The Kubernetes template passes JOB_NAME, so a row traces to its Job."""
    namespace = s3gc_module["init_run_log"].__globals__
    monkeypatch.setitem(namespace, "args", args_factory(runid="s3gc-delete-42"))
    monkeypatch.setitem(namespace, "ch_writer", RecordingCH())
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")

    s3gc_module["init_run_log"]()

    assert namespace["run_id"] == "s3gc-delete-42"


def test_missing_create_grant_degrades_to_stdout_only(
    s3gc_module, args_factory, monkeypatch, caplog
):
    """A cleanup must not fail because it could not create its own log table."""
    namespace = s3gc_module["init_run_log"].__globals__

    class NoGrantCH:
        def command(self, query):
            raise RuntimeError("Not enough privileges")

    monkeypatch.setitem(namespace, "args", args_factory())
    monkeypatch.setitem(namespace, "ch_writer", NoGrantCH())
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")

    with caplog.at_level("WARNING"):
        s3gc_module["init_run_log"]()

    assert namespace["run_log_enabled"] is False
    assert "run log unavailable" in caplog.text


def test_run_log_disabled_creates_no_table(s3gc_module, args_factory, monkeypatch):
    """--runlog false must not touch the cluster at all."""
    namespace = s3gc_module["init_run_log"].__globals__
    writer = RecordingCH()
    monkeypatch.setitem(namespace, "args", args_factory(runlog_flag=False))
    monkeypatch.setitem(namespace, "ch_writer", writer)

    s3gc_module["init_run_log"]()

    assert writer.commands == []
    assert namespace["run_log_enabled"] is False


def test_a_failed_run_log_write_never_fails_the_run(
    s3gc_module, args_factory, monkeypatch, caplog
):
    """The audit trail must not be able to kill a delete that is mid-flight."""
    attempts = []

    class BrokenWriter:
        def insert(self, *a, **k):
            attempts.append(1)
            raise RuntimeError("table went away")

    namespace = _enable_run_log(s3gc_module, monkeypatch, BrokenWriter())
    monkeypatch.setitem(namespace, "args", args_factory())
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")

    with caplog.at_level("WARNING"):
        s3gc_module["run_log"]("checkpoint", "batch done")
        s3gc_module["run_log"]("checkpoint", "another batch")

    # Disabled after the first failure, not retried once per batch for hours.
    assert attempts == [1]
    assert namespace["run_log_enabled"] is False
    assert "disabling run log" in caplog.text


def test_run_log_redacts_secrets(s3gc_module, args_factory, monkeypatch):
    """A credential must not reach a table that outlives the run."""
    writer = RecordingCH()
    namespace = _enable_run_log(s3gc_module, monkeypatch, writer)
    monkeypatch.setitem(namespace, "args", args_factory())
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")
    monkeypatch.setattr(
        s3gc_module["LogFormatter"], "filter_strings", ["super-secret-key"]
    )

    s3gc_module["run_log"]("error", "failed with key super-secret-key in it")

    message = writer.inserts[0][1][0][4]
    assert "super-secret-key" not in message
    assert "****" in message


def test_run_log_writes_off_the_streaming_session(
    s3gc_module, args_factory, monkeypatch
):
    """Same rule as tombstones: never ch_client while the anti-join streams.

    A run-log insert on the streaming client is a second query on a held
    session, which ClickHouse rejects with SESSION_IS_LOCKED (373) — and it
    would do so mid-delete, the worst possible moment.
    """
    namespace = s3gc_module["do_use"].__globals__
    streaming = StreamingCH(blocks=[[("orphan-a", 10, "time")]])
    writer = RecordingCH()

    class SuccessfulMinio:
        def remove_objects(self, bucket, objects):
            return iter(())

    monkeypatch.setitem(namespace, "args", args_factory())
    monkeypatch.setitem(namespace, "ch_client", streaming)
    monkeypatch.setitem(namespace, "ch_writer", writer)
    monkeypatch.setitem(namespace, "minio_client", SuccessfulMinio())
    monkeypatch.setitem(namespace, "run_log_enabled", True)
    monkeypatch.setitem(namespace, "run_id", "test-run")
    monkeypatch.setitem(namespace, "log_tname", "`s3objects_for_s3_log`")

    s3gc_module["do_use"]()

    assert streaming.inserts == []
    tables = [insert[0] for insert in writer.inserts]
    assert "`s3objects_for_s3`" in tables          # tombstone
    assert "`s3objects_for_s3_log`" in tables      # run-log rows


def test_delete_batches_are_recorded_durably(s3gc_module, args_factory, monkeypatch):
    """If the pod is gone, these rows are what say how far the delete got."""
    namespace = s3gc_module["do_use"].__globals__
    client = RecordingCH(blocks=[[("orphan-a", 10, "time"), ("orphan-b", 20, "time")]])

    class SuccessfulMinio:
        def remove_objects(self, bucket, objects):
            return iter(())

    monkeypatch.setitem(namespace, "args", args_factory(deletebatchsize=1))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "ch_writer", client)
    monkeypatch.setitem(namespace, "minio_client", SuccessfulMinio())
    monkeypatch.setitem(namespace, "run_log_enabled", True)
    monkeypatch.setitem(namespace, "run_id", "test-run")
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")

    s3gc_module["do_use"]()

    events = [
        (row[3], row[5], row[6])
        for table, rows, _ in client.inserts
        if table == "`aux_log`"
        for row in rows
    ]
    checkpoints = [event for event in events if event[0] == "checkpoint"]
    assert len(checkpoints) == 2
    # Running totals, so a truncated log still shows how far it got.
    assert checkpoints[0][1] == 1 and checkpoints[1][1] == 2
    assert checkpoints[-1][2] == 30
    assert any(event[0] == "finish" for event in events)


def test_run_log_table_is_never_truncated(s3gc_module, args_factory, monkeypatch):
    """The aux table is scratch space; the run log is the record. Only one is wiped."""
    namespace = s3gc_module["do_use"].__globals__
    client = RecordingCH(blocks=[])

    monkeypatch.setitem(
        namespace, "args", args_factory(keepdata_flag=False, dryrun_flag=False)
    )
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "ch_writer", client)
    monkeypatch.setitem(namespace, "run_log_enabled", True)
    monkeypatch.setitem(namespace, "run_id", "test-run")
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")

    s3gc_module["do_use"]()

    truncates = [query for query in client.commands if "TRUNCATE" in query]
    assert truncates == ["TRUNCATE TABLE `s3objects_for_s3`"]
    assert not any("aux_log" in query for query in truncates)


def test_run_log_records_the_scope_of_the_run(s3gc_module, args_factory, monkeypatch):
    """Every row is self-describing evidence, not just a message."""
    writer = RecordingCH()
    namespace = _enable_run_log(s3gc_module, monkeypatch, writer)
    monkeypatch.setitem(
        namespace,
        "args",
        args_factory(s3bucket="the-bucket", s3path="pre/fix/", s3diskname="gcs",
                     clustername="prod", dryrun_flag=True, chhost="replica-0"),
    )
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")

    s3gc_module["run_log"]("start", "dry-run phase started", phase="run")

    row = dict(zip(s3gc_module["RUN_LOG_COLUMNS"], writer.inserts[0][1][0]))
    assert row["run_id"] == "test-run"
    assert row["phase"] == "run" and row["event"] == "start"
    assert row["s3bucket"] == "the-bucket" and row["s3path"] == "pre/fix/"
    assert row["s3diskname"] == "gcs" and row["clustername"] == "prod"
    assert row["dryrun"] is True and row["chhost"] == "replica-0"


def test_collect_reports_progress_for_long_runs(
    s3gc_module, args_factory, monkeypatch, caplog
):
    """A multi-hour collect used to emit nothing at INFO until it finished."""
    import datetime

    namespace = s3gc_module["do_collect"].__globals__
    now = datetime.datetime.now(datetime.timezone.utc)

    class Obj:
        def __init__(self, name):
            self.object_name = name
            self.size = 1
            self.last_modified = now - datetime.timedelta(days=2)

    class Minio:
        def list_objects(self, bucket, prefix, recursive, start_after):
            return iter(Obj(f"object-{index}") for index in range(200_000))

    writer = RecordingCH()
    monkeypatch.setitem(
        namespace,
        "args",
        args_factory(age=0, collectbatchsize=50_000, total=None, collectafter="",
                     s3path="", createdatabase_flag=False,
                     drop_collecttable_flag=False, samples=4),
    )
    monkeypatch.setitem(namespace, "minio_client", Minio())
    monkeypatch.setitem(namespace, "ch_client", RecordingCH())
    monkeypatch.setitem(namespace, "ch_writer", writer)
    monkeypatch.setitem(namespace, "tname", "`aux`")
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")
    monkeypatch.setitem(namespace, "run_log_enabled", True)
    monkeypatch.setitem(namespace, "run_id", "test-run")

    with caplog.at_level("INFO", logger="s3gc_test"):
        s3gc_module["do_collect"]()

    assert "collect progress" in caplog.text
    events = [
        row[3] for table, rows, _ in writer.inserts if table == "`aux_log`" for row in rows
    ]
    assert events.count("progress") == 2      # throttled to every 100k
    assert events[-1] == "finish"


@pytest.mark.parametrize(
    ("replacement", "message"),
    [
        (("RUNLOG=true", "RUNLOG=maybe"), "RUNLOG must be true or false"),
        (("RUNLOG=true", "RUNLOG="), "RUNLOG must be true or false"),
    ],
)
def test_renderer_validates_runlog(tmp_path, replacement, message):
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "runlog.env"
    config_path.write_text(source.replace(*replacement))

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 64
    assert message in result.stderr


def test_renderer_defaults_runlog_on_for_legacy_env_files(tmp_path):
    """Pre-existing env files must keep rendering, with the run log enabled."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    without = "\n".join(
        line for line in source.splitlines() if not line.startswith("RUNLOG=")
    )
    config_path = tmp_path / "legacy.env"
    config_path.write_text(without)

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "S3GC_RUNLOG_FLAG" in result.stdout
    assert 'value: "true"' in result.stdout


def test_renderer_uses_the_job_name_as_the_run_id(tmp_path):
    """A run-log row must trace back to the Job that wrote it."""
    config_path = tmp_path / "runid.env"
    config_path.write_text((ROOT / "deploy/kubernetes/example.env").read_text())

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 0
    assert "- name: S3GC_RUNID" in result.stdout
    assert 'value: "s3gc-example-dry-run"' in result.stdout


@pytest.mark.parametrize("hours", ["0", "1", "23"])
def test_renderer_rejects_useage_below_the_floor(tmp_path, hours):
    """A bad window must fail at render time, not after a Job is applied."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "short.env"
    config_path.write_text(source.replace("USEAGE_HOURS=24", f"USEAGE_HOURS={hours}"))

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 64
    assert "USEAGE_HOURS must be at least 24" in result.stderr


def test_renderer_allows_a_short_window_for_dev_automation(tmp_path):
    """The one non-production phase, already documented as such."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "dev.env"
    config_path.write_text(
        source.replace("USEAGE_HOURS=24", "USEAGE_HOURS=0")
        .replace("PHASE=dry-run", "PHASE=dev-automation")
        .replace("DELETE_CONFIRMATION=", "DELETE_CONFIRMATION=DELETE_ORPHANS")
    )

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True, text=True, check=False,
    )

    assert result.returncode == 0, result.stderr
    assert 'value: "0"' in result.stdout


def test_only_dev_automation_passes_the_short_window_flag(tmp_path):
    """The prod phases must never hand s3gc the escape hatch."""
    calls_path = tmp_path / "calls"
    fake_python = tmp_path / "python"
    fake_python.write_text(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$CALLS_PATH\"\n"
    )
    fake_python.chmod(0o755)

    def run(phase):
        calls_path.write_text("")
        subprocess.run(
            ["sh", str(ROOT / "docker/kubernetes-entrypoint.sh")],
            env={
                **os.environ,
                "PATH": f"{tmp_path}:{os.environ['PATH']}",
                "CALLS_PATH": str(calls_path),
                "S3GC_PHASE": phase,
                "S3GC_DELETE_CONFIRMATION": "DELETE_ORPHANS",
                "S3GC_CLUSTERNAME": "cluster",
                "S3GC_EXPECTED_REPLICAS": "2",
            },
            capture_output=True, text=True, check=False,
        )
        return calls_path.read_text()

    for phase in ("collect", "dry-run", "delete"):
        assert "--dev-allow-short-useage" not in run(phase), phase
    dev_calls = run("dev-automation")
    assert dev_calls.count("--dev-allow-short-useage=true") == 2
    assert "--dev-allow-short-useage\n" not in dev_calls


def test_useafter_escapes_quotes(s3gc_module, args_factory, monkeypatch):
    """An object name containing a quote must not terminate the literal."""
    sql = _antijoin_sql(
        s3gc_module, args_factory, monkeypatch, useafter="odd'name"
    )

    assert r"s3o.objpath > 'odd\'name'" in sql


def test_topology_is_rechecked_for_every_sample(
    s3gc_module, args_factory, monkeypatch
):
    """The preflight is point-in-time; this loop can run for hours.

    A replica that drops out mid-run takes its references with it, so blobs it
    alone holds start looking orphaned. Re-check before each sample and fail
    closed rather than delete against a shrunken reference scope.
    """
    namespace = s3gc_module["do_use"].__globals__

    class ShrinkingCluster(FakeCH):
        """Loses a replica after the first sample's preflight."""

        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            self.preflights = 0

        def query(self, query):
            if "clusterAllReplicas" in query and "system.one" in query:
                self.preflights += 1
                return QueryResult(2 if self.preflights == 1 else 1)
            return super().query(query)

    class SuccessfulMinio:
        def remove_objects(self, bucket, objects):
            return iter(())

    client = ShrinkingCluster(blocks=[])
    monkeypatch.setitem(namespace, "args", args_factory(samples=2))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "ch_writer", RecordingCH())
    monkeypatch.setitem(namespace, "minio_client", SuccessfulMinio())

    with pytest.raises(RuntimeError, match="replica preflight failed"):
        s3gc_module["do_use"]()

    # Once up front, then again before sample 0 -- the earliest re-check, which
    # is where the shrunken topology is caught. The run never reaches sample 1.
    assert client.preflights == 2


def test_dry_run_does_not_require_a_cluster_preflight(
    s3gc_module, args_factory, monkeypatch
):
    """Reading is safe; only the destructive path needs the topology check."""
    namespace = s3gc_module["do_use"].__globals__

    def refuse():
        raise AssertionError("dry run must not require preflight")

    monkeypatch.setitem(namespace, "args", args_factory(dryrun_flag=True, samples=2))
    monkeypatch.setitem(namespace, "ch_client", FakeCH())
    monkeypatch.setitem(namespace, "preflight_cluster", refuse)

    s3gc_module["do_use"]()


# ---------------------------------------------------------------------------
# Regression tests: explicit --collectdatabase (Magellan HANDOFF.md item #1).
#
# A production collect Job failed safely when an unqualified
# COLLECTTABLEPREFIX created its auxiliary table in the ClickHouse user's
# current database instead of the intended one. Database qualification was
# implicit in a single dotted string and easy to omit.
# ---------------------------------------------------------------------------


def test_collectdatabase_qualifies_an_unqualified_prefix(monkeypatch):
    """--collectdatabase must work without embedding a dot in the prefix."""
    module = _load_with_env(
        monkeypatch,
        S3GC_COLLECTDATABASE="aux_db",
        S3GC_COLLECTTABLEPREFIX="s3gc_run_",
    )
    assert module["dbname"] == "`aux_db`"
    assert module["tname"] == "`aux_db`.`s3gc_run_s3`"
    assert module["log_tname"] == "`aux_db`.`s3gc_run_s3_log`"


def test_collectdatabase_matching_embedded_database_is_accepted(monkeypatch):
    """The same database given both ways is not a conflict."""
    module = _load_with_env(
        monkeypatch,
        S3GC_COLLECTDATABASE="aux_db",
        S3GC_COLLECTTABLEPREFIX="aux_db.s3gc_run_",
    )
    assert module["tname"] == "`aux_db`.`s3gc_run_s3`"


def test_collectdatabase_conflicting_with_embedded_database_is_rejected(monkeypatch):
    """A mismatched pair must fail closed rather than silently pick one."""
    with pytest.raises(ValueError, match="conflicts"):
        _load_with_env(
            monkeypatch,
            S3GC_COLLECTDATABASE="aux_db",
            S3GC_COLLECTTABLEPREFIX="other_db.s3gc_run_",
        )


def test_embedded_database_alone_still_works(monkeypatch):
    """Existing deployments that only dot-qualify the prefix are unaffected."""
    module = _load_with_env(
        monkeypatch, S3GC_COLLECTTABLEPREFIX="aux_db.s3gc_run_"
    )
    assert module["dbname"] == "`aux_db`"
    assert module["tname"] == "`aux_db`.`s3gc_run_s3`"


def test_unqualified_prefix_without_collectdatabase_still_works(monkeypatch):
    """No database anywhere keeps using the ClickHouse session's current one."""
    module = _load_with_env(
        monkeypatch, S3GC_COLLECTTABLEPREFIX="s3gc_run_"
    )
    assert module["dbname"] is None
    assert module["tname"] == "`s3gc_run_s3`"


def test_renderer_omits_unset_collectdatabase(tmp_path):
    """COLLECTDATABASE is optional: an env file without it must keep rendering."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    without = "\n".join(
        line for line in source.splitlines() if not line.startswith("COLLECTDATABASE=")
    )
    config_path = tmp_path / "legacy.env"
    config_path.write_text(without)

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "S3GC_COLLECTDATABASE" not in result.stdout


def test_renderer_keeps_configured_collectdatabase(tmp_path):
    """An explicit auxiliary database must reach the container."""
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    config_path = tmp_path / "qualified.env"
    config_path.write_text(source.replace("COLLECTDATABASE=s3gc", "COLLECTDATABASE=aux_db"))

    result = subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), config_path],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "S3GC_COLLECTDATABASE" in result.stdout
    assert '"aux_db"' in result.stdout


def test_samples_mismatch_check_uses_the_qualified_database(
    s3gc_module, args_factory, monkeypatch
):
    """The partition-key lookup must use dbname, not always currentDatabase().

    check_samples_match_partitioning() previously always queried
    `WHERE database = currentDatabase()`, so it silently found nothing and
    skipped the mismatch warning whenever the auxiliary table lived in a
    database other than the ClickHouse user's current one.
    """
    namespace = s3gc_module["check_samples_match_partitioning"].__globals__

    class RecordingCH:
        def __init__(self):
            self.queries = []

        def query(self, query):
            self.queries.append(query)
            return QueryResult("CRC32(objpath) % 4")

    client = RecordingCH()
    monkeypatch.setitem(namespace, "args", args_factory(samples=3))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "tname", "`aux_db`.`aux`")
    monkeypatch.setitem(namespace, "dbname", "`aux_db`")

    s3gc_module["check_samples_match_partitioning"]()

    assert "currentDatabase()" not in client.queries[0]
    assert "database = 'aux_db'" in client.queries[0]


def test_samples_mismatch_check_matches_a_qualified_table_name(
    s3gc_module, args_factory, monkeypatch, caplog
):
    """The partition-key lookup must use the bare table name.

    Splitting a qualified tname such as `aux_db`.`aux` left a stray backtick
    on the table component, so system.tables returned no row and the
    --samples mismatch warning was skipped silently.
    """
    namespace = s3gc_module["check_samples_match_partitioning"].__globals__

    class SystemTablesCH:
        def __init__(self):
            self.queries = []

        def query(self, query):
            self.queries.append(query)
            if "database = 'aux_db' AND name = 'aux'" in query:
                return QueryResult("CRC32(objpath) % 4")
            return QueryResult(None)

    client = SystemTablesCH()
    monkeypatch.setitem(namespace, "args", args_factory(samples=3))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "tname", "`aux_db`.`aux`")
    monkeypatch.setitem(namespace, "dbname", "`aux_db`")
    monkeypatch.setitem(namespace, "aux_table_name", "aux")

    with caplog.at_level("WARNING"):
        s3gc_module["check_samples_match_partitioning"]()

    assert "name = 'aux'" in client.queries[0]
    assert "does not match" in caplog.text


def test_image_disables_stdout_buffering():
    """A Job killed at activeDeadlineSeconds used to lose its buffered tail.

    stdout is a pipe under Kubernetes so print() is block-buffered, and Python's
    default SIGTERM handling exits without flushing -- taking the closing
    "s3gc: OK" with it, and interleaving the dev-automation shell echoes wrongly
    against the Python output.
    """
    dockerfile = (ROOT / "docker/Dockerfile").read_text()

    assert "ENV PYTHONUNBUFFERED=1" in dockerfile


# --- Replicated-database replica preflight -----------------------------------
#
# Every DDL in a ClickHouse Replicated database waits for all registered
# replicas. One dead replica turned the collect phase's first CREATE TABLE into
# a 180 s wait ending in TIMEOUT_EXCEEDED (159), which the HTTP client surfaced
# only as IncompleteRead. These pin the up-front check that replaces it.
#
# Liveness comes from system.clusters.is_active (the replica's Keeper session),
# never from clusterAllReplicas: that connects to the other replicas as the
# database's cluster_username, `default` unless configured, so a hardened
# `default` user failed the check on a healthy database.


class ReplicaLivenessCH:
    def __init__(
        self,
        snapshots=(),
        current_database="default",
        engine="Replicated",
        session_timeout_ms=30000,
        liveness_error=None,
        configured_cluster_rows=(),
    ):
        self.engine = engine
        self.configured_cluster_rows = list(configured_cluster_rows)
        self.snapshots = [list(snapshot) for snapshot in snapshots]
        self.current_database = current_database
        self.session_timeout_ms = session_timeout_ms
        self.liveness_error = liveness_error
        self.queries = []

    def query(self, query):
        self.queries.append(query)
        if "currentDatabase()" in query:
            return QueryResult(self.current_database)
        if "system.databases" in query:
            result = QueryResult(self.engine)
            result.result_rows = [(self.engine,)] if self.engine else []
            return result
        if "system.zookeeper_connection" in query:
            return QueryResult(self.session_timeout_ms)
        if "system.clusters" in query:
            if self.liveness_error:
                raise self.liveness_error
            result = QueryResult(None)
            rows = self.snapshots.pop(0) if len(self.snapshots) > 1 else self.snapshots[0]
            # A configured cluster named like the database shares its rows in
            # system.clusters, but has no database replica name.
            if "database_replica_name" not in query:
                rows = rows + self.configured_cluster_rows
            result.result_rows = rows
            return result
        raise AssertionError(query)


BOTH_ACTIVE = [("replica-0.example", 9000, 1), ("replica-1.example", 9000, 1)]
SECOND_INACTIVE = [("replica-0.example", 9000, 1), ("replica-1.example", 9000, 0)]
SECOND_UNKNOWN = [("replica-0.example", 9000, 1), ("replica-1.example", 9000, None)]


@pytest.fixture
def sleeps(s3gc_module, monkeypatch):
    recorded = []
    monkeypatch.setattr(s3gc_module["time"], "sleep", recorded.append)
    return recorded


def _replica_preflight(s3gc_module, monkeypatch, ch, dbname="`gcdb`", margin_ms=1000, recheck=True):
    namespace = s3gc_module["preflight_database_replicas"].__globals__
    monkeypatch.setitem(namespace, "ch_client", ch)
    monkeypatch.setitem(namespace, "dbname", dbname)
    monkeypatch.setattr(namespace["args"], "replica_liveness_margin_ms", margin_ms)
    monkeypatch.setattr(namespace["args"], "replica_liveness_recheck", recheck)
    return s3gc_module["preflight_database_replicas"]


def test_replica_liveness_margin_defaults_to_one_second(s3gc_module):
    assert s3gc_module["args"].replica_liveness_margin_ms == 1000


def test_replica_liveness_recheck_is_off_by_default(s3gc_module):
    assert s3gc_module["args"].replica_liveness_recheck is False


def test_replica_preflight_without_recheck_does_not_wait(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE])
    _replica_preflight(s3gc_module, monkeypatch, ch, recheck=False)()

    assert sleeps == []


def test_replica_preflight_without_recheck_still_rejects_an_inactive_replica(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[SECOND_INACTIVE])
    preflight = _replica_preflight(s3gc_module, monkeypatch, ch, recheck=False)

    with pytest.raises(s3gc_module["UserVisibleError"], match="replica-1.example:9000"):
        preflight()


def test_replica_preflight_ignores_a_same_named_configured_cluster(s3gc_module, monkeypatch, sleeps):
    # Seen on 26.1: a configured cluster named like the Replicated database
    # adds its own rows to system.clusters, with is_active NULL.
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE], configured_cluster_rows=[("localhost", 9000, None)])
    _replica_preflight(s3gc_module, monkeypatch, ch)()


@pytest.mark.parametrize(
    "cli, env",
    [
        (["--replica-liveness-margin-ms", "-1"], {}),
        ([], {"S3GC_REPLICA_LIVENESS_MARGIN_MS": "-1"}),
    ],
)
def test_negative_replica_liveness_margin_is_rejected(cli, env):
    # A negative margin would re-check before Keeper can expire a crashed
    # replica's session, or hand time.sleep() a negative duration.
    result = subprocess.run(
        [sys.executable, str(ROOT / "s3gc.py"), *cli],
        env={**os.environ, **env},
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode != 0
    assert "replica_liveness_margin_ms" in result.stderr


def test_replica_preflight_skips_a_non_replicated_database(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[[]], engine="Atomic")
    _replica_preflight(s3gc_module, monkeypatch, ch)()

    assert not any("system.clusters" in query for query in ch.queries)


def test_replica_preflight_does_not_wait_for_a_non_replicated_database(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[[]], engine="Atomic")
    _replica_preflight(s3gc_module, monkeypatch, ch)()

    assert sleeps == []


def test_replica_preflight_warns_when_a_replicated_database_lists_no_replicas(
    s3gc_module, monkeypatch, caplog, sleeps
):
    # Nothing to check, so the run continues -- but say so, rather than let a
    # missing system.clusters entry silently disable the check.
    ch = ReplicaLivenessCH(snapshots=[[]])

    with caplog.at_level("WARNING"):
        _replica_preflight(s3gc_module, monkeypatch, ch)()

    assert "lists no replicas" in caplog.text


def test_replica_preflight_warns_when_second_liveness_read_has_no_replicas(
    s3gc_module, monkeypatch, caplog, sleeps
):
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE, []])
    preflight = _replica_preflight(s3gc_module, monkeypatch, ch, recheck=True)

    with caplog.at_level("INFO"):
        preflight()

    assert sleeps == [31]
    assert "lists no replicas" in caplog.text
    assert "preflight passed" not in caplog.text


def test_replica_preflight_ignores_a_same_named_cluster_for_an_atomic_database(s3gc_module, monkeypatch, sleeps):
    # system.clusters also lists configured clusters. An Atomic database that
    # shares a cluster's name must not be checked: its DDL is local.
    ch = ReplicaLivenessCH(snapshots=[SECOND_INACTIVE], engine="Atomic")
    _replica_preflight(s3gc_module, monkeypatch, ch)()

    assert not any("system.clusters" in query for query in ch.queries)


def test_replica_preflight_passes_when_every_replica_stays_active(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE])

    _replica_preflight(s3gc_module, monkeypatch, ch)()


def test_replica_preflight_never_connects_to_other_replicas(s3gc_module, monkeypatch, sleeps):
    # Regression: clusterAllReplicas authenticated to the other replicas as
    # `default`, failing a healthy database whose `default` user was hardened.
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE])
    _replica_preflight(s3gc_module, monkeypatch, ch)()

    assert not any("clusterAllReplicas" in query for query in ch.queries)


def test_replica_preflight_reads_replica_liveness_from_system_clusters(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE])
    _replica_preflight(s3gc_module, monkeypatch, ch)()

    assert any("is_active" in query and "system.clusters" in query for query in ch.queries)


def test_replica_preflight_looks_up_the_auxiliary_tables_database(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE])
    _replica_preflight(s3gc_module, monkeypatch, ch, dbname="`gcdb`")()

    assert any("cluster = 'gcdb'" in query for query in ch.queries)


def test_replica_preflight_defaults_to_the_current_database(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE], current_database="userdb")
    _replica_preflight(s3gc_module, monkeypatch, ch, dbname=None)()

    assert any("cluster = 'userdb'" in query for query in ch.queries)


def test_replica_preflight_rejects_an_inactive_replica(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[SECOND_INACTIVE])
    preflight = _replica_preflight(s3gc_module, monkeypatch, ch)

    with pytest.raises(s3gc_module["UserVisibleError"], match="replica-1.example:9000"):
        preflight()


def test_replica_preflight_rejects_an_inactive_replica_without_waiting(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[SECOND_INACTIVE])
    preflight = _replica_preflight(s3gc_module, monkeypatch, ch)

    with pytest.raises(s3gc_module["UserVisibleError"]):
        preflight()
    assert sleeps == []


def test_replica_preflight_error_does_not_name_an_active_replica(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[SECOND_INACTIVE])
    preflight = _replica_preflight(s3gc_module, monkeypatch, ch)

    with pytest.raises(s3gc_module["UserVisibleError"]) as error:
        preflight()
    assert "replica-0.example" not in str(error.value)


def test_replica_preflight_rejects_a_replica_of_unknown_liveness(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[SECOND_UNKNOWN])
    preflight = _replica_preflight(s3gc_module, monkeypatch, ch)

    with pytest.raises(s3gc_module["UserVisibleError"], match="replica-1.example:9000"):
        preflight()


def test_replica_preflight_waits_the_keeper_session_timeout_plus_margin(s3gc_module, monkeypatch, sleeps):
    # A replica that crashed moments ago stays is_active until Keeper expires
    # its session, so look again only after that.
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE], session_timeout_ms=45000)
    _replica_preflight(s3gc_module, monkeypatch, ch, margin_ms=1500)()

    assert sleeps == [46.5]


def test_replica_preflight_rejects_a_replica_that_expires_during_the_wait(s3gc_module, monkeypatch, sleeps):
    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE, SECOND_INACTIVE])
    preflight = _replica_preflight(s3gc_module, monkeypatch, ch)

    with pytest.raises(s3gc_module["UserVisibleError"], match="replica-1.example:9000"):
        preflight()


def test_replica_preflight_warns_when_liveness_cannot_be_read(s3gc_module, monkeypatch, caplog, sleeps):
    # An older server without is_active must keep the pre-check behaviour,
    # not block every run -- but say the check was skipped.
    from clickhouse_connect.driver.exceptions import DatabaseError

    ch = ReplicaLivenessCH(snapshots=[BOTH_ACTIVE], liveness_error=DatabaseError("UNKNOWN_IDENTIFIER is_active"))

    with caplog.at_level("WARNING"):
        _replica_preflight(s3gc_module, monkeypatch, ch)()

    assert "UNKNOWN_IDENTIFIER is_active" in caplog.text


def _record_main_steps(s3gc_module, args_factory, monkeypatch, preflight_error=None):
    namespace = s3gc_module["main"].__globals__
    steps = []

    def step(name, error=None):
        def run(*_args, **_kwargs):
            steps.append(name)
            if error:
                raise error
        return run

    monkeypatch.setitem(
        namespace,
        "args",
        args_factory(usecollected_flag=False, collectonly_flag=True, debug_flag=False, dryrun_flag=False),
    )
    monkeypatch.setitem(namespace, "connect_to_ch", step("connect_to_ch"))
    monkeypatch.setitem(namespace, "preflight_database_replicas", step("preflight_database_replicas", preflight_error))
    monkeypatch.setitem(namespace, "init_run_log", step("init_run_log"))
    monkeypatch.setitem(namespace, "connect_to_s3", step("connect_to_s3"))
    monkeypatch.setitem(namespace, "do_collect", step("do_collect"))
    monkeypatch.setitem(namespace, "graceful_exit", step("graceful_exit"))
    return namespace["main"], steps


def test_main_checks_database_replicas_before_any_ddl(s3gc_module, args_factory, monkeypatch):
    main, steps = _record_main_steps(s3gc_module, args_factory, monkeypatch)
    main()

    assert steps[:3] == ["connect_to_ch", "preflight_database_replicas", "init_run_log"]


def test_main_stops_before_any_ddl_when_a_replica_is_down(s3gc_module, args_factory, monkeypatch):
    error = s3gc_module["UserVisibleError"]("replica down")
    main, steps = _record_main_steps(s3gc_module, args_factory, monkeypatch, preflight_error=error)

    with pytest.raises(SystemExit) as exit_info:
        main()

    assert (exit_info.value.code, steps) == (1, ["connect_to_ch", "preflight_database_replicas"])


# ---------------------------------------------------------------------------
# Per-key DeleteObjects retries. S3 can answer HTTP 200 with per-key errors in
# the body; two production delete attempts stopped on InternalError that way.
# ---------------------------------------------------------------------------


class KeyDeleteError:
    """Stand-in for minio.deleteobjects.DeleteError."""

    def __init__(self, name, code="InternalError"):
        self.name = name
        self.code = code
        self.message = "We encountered an internal error. Please try again."
        self.version_id = None


class ScriptedMinio:
    """Answers each remove_objects() call with the next scripted error list."""

    def __init__(self, responses, journal=None):
        self.responses = list(responses)
        self.requests = []
        self.journal = journal if journal is not None else []

    def remove_objects(self, bucket, objects):
        names = [obj.name for obj in objects]
        self.requests.append(names)
        self.journal.append(("delete", names))
        return iter(self.responses.pop(0))


class JournalCH(RecordingCH):
    def __init__(self, journal, **kwargs):
        super().__init__(**kwargs)
        self.journal = journal

    def insert(self, table, rows, column_names):
        super().insert(table, rows, column_names)
        if "active" in column_names:
            self.journal.append(("tombstone", [row[0] for row in rows]))


ROWS_ABC = [("object-a", 10, "time"), ("object-b", 20, "time"), ("object-c", 30, "time")]


def _setup_retry(
    s3gc_module, args_factory, monkeypatch, responses, rows=ROWS_ABC, clock=None, **overrides
):
    namespace = s3gc_module["do_use"].__globals__
    journal = []
    client = JournalCH(journal, blocks=[rows])
    minio = ScriptedMinio(responses, journal)
    sleeps = []
    monkeypatch.setitem(namespace, "args", args_factory(**overrides))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "ch_writer", client)
    monkeypatch.setitem(namespace, "minio_client", minio)
    monkeypatch.setitem(namespace, "_sleep", sleeps.append)
    # Full jitter draws from [0, cap]; take the cap so delays are deterministic.
    monkeypatch.setitem(namespace, "_jitter", lambda low, high: high)
    monkeypatch.setitem(namespace, "_monotonic", clock or (lambda: 0.0))
    return namespace, client, minio, sleeps, journal


def _tombstoned(client):
    return [row[0] for _, rows, columns in client.inserts if "active" in columns for row in rows]


def test_transient_delete_errors_are_retried_for_failed_keys_only(
    s3gc_module, args_factory, monkeypatch
):
    _, client, minio, sleeps, _ = _setup_retry(
        s3gc_module, args_factory, monkeypatch, [[KeyDeleteError("object-b")], []]
    )

    s3gc_module["do_use"]()

    assert minio.requests == [["object-a", "object-b", "object-c"], ["object-b"]]
    assert _tombstoned(client) == ["object-a", "object-c", "object-b"]
    assert sleeps == [1]


def test_confirmed_deletes_are_checkpointed_before_a_retry(
    s3gc_module, args_factory, monkeypatch
):
    """A crash or Job deadline during a retry must not lose S3-confirmed deletes."""
    _, _, _, _, journal = _setup_retry(
        s3gc_module, args_factory, monkeypatch, [[KeyDeleteError("object-b")], []]
    )

    s3gc_module["do_use"]()

    assert journal == [
        ("delete", ["object-a", "object-b", "object-c"]),
        ("tombstone", ["object-a", "object-c"]),
        ("delete", ["object-b"]),
        ("tombstone", ["object-b"]),
    ]


def test_retry_backoff_is_exponential_and_bounded_by_retry_count(
    s3gc_module, args_factory, monkeypatch
):
    still_failing = [KeyDeleteError("object-b")]
    _, client, minio, sleeps, _ = _setup_retry(
        s3gc_module,
        args_factory,
        monkeypatch,
        [still_failing] * 3,
        s3_delete_retries=2,
    )

    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert minio.requests == [
        ["object-a", "object-b", "object-c"],
        ["object-b"],
        ["object-b"],
    ]
    assert sleeps == [1, 2]
    assert _tombstoned(client) == ["object-a", "object-c"]


def test_retry_stops_at_the_elapsed_deadline(s3gc_module, args_factory, monkeypatch):
    """Resends hold the ClickHouse stream open, so wall time is bounded too."""
    import itertools

    times = itertools.chain([0.0], itertools.repeat(1000.0))
    _, client, minio, sleeps, _ = _setup_retry(
        s3gc_module,
        args_factory,
        monkeypatch,
        [[KeyDeleteError("object-b")], []],
        clock=lambda: next(times),
    )

    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert len(minio.requests) == 1
    assert sleeps == []
    assert _tombstoned(client) == ["object-a", "object-c"]


@pytest.mark.parametrize("code", ["AccessDenied", "NoSuchBucket", None])
def test_non_retryable_error_in_a_batch_stops_retries(
    s3gc_module, args_factory, monkeypatch, code
):
    _, client, minio, sleeps, _ = _setup_retry(
        s3gc_module,
        args_factory,
        monkeypatch,
        [[KeyDeleteError("object-b"), KeyDeleteError("object-c", code=code)]],
    )

    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert len(minio.requests) == 1
    assert sleeps == []
    assert _tombstoned(client) == ["object-a"]


@pytest.mark.parametrize("name", [None, "object-not-sent"])
def test_uncorrelatable_delete_error_tombstones_nothing(
    s3gc_module, args_factory, monkeypatch, name
):
    """A failed key whose name does not match must never be tombstoned as deleted."""
    _, client, minio, sleeps, _ = _setup_retry(
        s3gc_module, args_factory, monkeypatch, [[KeyDeleteError(name)]]
    )

    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert len(minio.requests) == 1
    assert sleeps == []
    assert _tombstoned(client) == []


def test_retry_error_must_name_a_key_from_the_resent_request(
    s3gc_module, args_factory, monkeypatch
):
    """object-a was already confirmed; an error naming it on the resend is ambiguous."""
    _, client, minio, _, _ = _setup_retry(
        s3gc_module,
        args_factory,
        monkeypatch,
        [[KeyDeleteError("object-b")], [KeyDeleteError("object-a")]],
    )

    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert minio.requests == [["object-a", "object-b", "object-c"], ["object-b"]]
    assert _tombstoned(client) == ["object-a", "object-c"]


def test_delete_retries_can_be_disabled(s3gc_module, args_factory, monkeypatch):
    _, client, minio, sleeps, _ = _setup_retry(
        s3gc_module,
        args_factory,
        monkeypatch,
        [[KeyDeleteError("object-b")], []],
        s3_delete_retries=0,
    )

    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert len(minio.requests) == 1
    assert sleeps == []
    assert _tombstoned(client) == ["object-a", "object-c"]


def test_negative_delete_retry_count_is_rejected_before_deleting(
    s3gc_module, args_factory, monkeypatch
):
    _, _, minio, _, _ = _setup_retry(
        s3gc_module, args_factory, monkeypatch, [], s3_delete_retries=-1
    )

    with pytest.raises(ValueError, match="--s3-delete-retries"):
        s3gc_module["do_use"]()

    assert minio.requests == []


def test_retried_deletes_are_counted_once_in_checkpoints_and_run_log(
    s3gc_module, args_factory, monkeypatch
):
    namespace, client, _, _, _ = _setup_retry(
        s3gc_module, args_factory, monkeypatch, [[KeyDeleteError("object-b")], []]
    )
    monkeypatch.setitem(namespace, "run_log_enabled", True)
    monkeypatch.setitem(namespace, "run_id", "test-run")
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")

    s3gc_module["do_use"]()

    events = [
        (row[3], row[4], row[5], row[6])
        for table, rows, _ in client.inserts
        if table == "`aux_log`"
        for row in rows
    ]
    checkpoints = [event[2:] for event in events if event[0] == "checkpoint"]
    assert checkpoints == [(2, 40), (3, 60)]
    retries = [event for event in events if event[0] == "retry"]
    assert len(retries) == 1
    assert "InternalError" in retries[0][1]
    finish = [event for event in events if event[0] == "finish"]
    assert finish[0][2:] == (3, 60)
    assert _tombstoned(client) == ["object-a", "object-c", "object-b"]


def test_per_object_delete_path_is_not_retried(s3gc_module, args_factory, monkeypatch):
    """GCS has no DeleteObjects; its HTTP 5xx responses are retried by urllib3."""
    namespace, client, _, sleeps, _ = _setup_retry(
        s3gc_module, args_factory, monkeypatch, [], use_remove_objects=False
    )
    calls = []

    class PerObjectMinio:
        def remove_object(self, bucket, name):
            calls.append(name)
            if name == "object-b":
                raise RuntimeError("InternalError")

    monkeypatch.setitem(namespace, "minio_client", PerObjectMinio())

    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert calls == ["object-a", "object-b", "object-c"]
    assert sleeps == []
    assert _tombstoned(client) == ["object-a", "object-c"]


def test_delete_retry_count_defaults_to_three(monkeypatch):
    monkeypatch.delenv("S3GC_S3_DELETE_RETRIES", raising=False)
    module = _load_with_env(monkeypatch)
    assert module["args"].s3_delete_retries == 3


def test_delete_retry_count_is_read_from_the_environment(monkeypatch):
    module = _load_with_env(monkeypatch, S3GC_S3_DELETE_RETRIES="0")
    assert module["args"].s3_delete_retries == 0


# ---------------------------------------------------------------------------
# Drain-before-delete and concurrent per-object deletes.
#
# Problem: do_use() deleted between block reads of the anti-join stream. On GCS
# the per-object delete is slow, ClickHouse's HTTP send timeout aborted the
# stream, and the next block read failed.
# Acceptance criteria:
#   A. Delete path drains and closes a sample's stream before its first delete;
#      rows are bounded by --max-sample-rows (fail closed, before any delete).
#   B. --delete-concurrency runs per-object deletes in a thread pool.
#   C. The renderer maps DELETE_CONCURRENCY and MAX_SAMPLE_ROWS.
# ---------------------------------------------------------------------------


class JournalStreamCH(FakeCH):
    """Records when the anti-join stream opens, yields blocks and closes."""

    def __init__(self, journal, **kwargs):
        super().__init__(**kwargs)
        self.journal = journal

    def query_row_block_stream(self, query):
        owner = self
        blocks = self.blocks

        class Stream:
            def __enter__(self):
                owner.journal.append("open")

                def gen():
                    for block in blocks:
                        owner.journal.append("block")
                        yield block

                return gen()

            def __exit__(self, *exc):
                owner.journal.append("close")
                return False

        return Stream()

    def insert(self, table, rows, column_names):
        super().insert(table, rows, column_names)
        self.journal.append("tombstone")


class JournalObjectMinio:
    def __init__(self, journal, fail=()):
        self.journal = journal
        self.fail = set(fail)

    def remove_object(self, bucket, name):
        self.journal.append(f"delete:{name}")
        if name in self.fail:
            raise RuntimeError("boom")


def _journal_setup(s3gc_module, args_factory, monkeypatch, blocks, minio=None, **overrides):
    namespace = s3gc_module["do_use"].__globals__
    journal = []
    client = JournalStreamCH(journal, blocks=blocks)
    monkeypatch.setitem(namespace, "args", args_factory(**overrides))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "ch_writer", client)
    monkeypatch.setitem(namespace, "minio_client", minio or JournalObjectMinio(journal))
    return namespace, client, journal


def test_delete_drains_and_closes_the_stream_before_the_first_delete(
    s3gc_module, args_factory, monkeypatch
):
    blocks = [[("a", 1, "t"), ("b", 2, "t")], [("c", 3, "t")]]
    _, client, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, blocks,
        use_remove_objects=False, deletebatchsize=2,
    )
    s3gc_module["do_use"]()

    first_delete = next(i for i, e in enumerate(journal) if e.startswith("delete:"))
    assert journal[:first_delete] == ["open", "block", "block", "close"]
    # Every row is still deleted and tombstoned, in batches of two.
    assert [e for e in journal if e.startswith("delete:")] == ["delete:a", "delete:b", "delete:c"]
    assert [i[1] for i in client.inserts] == [
        [["a", 1, "t", False], ["b", 2, "t", False]],
        [["c", 3, "t", False]],
    ]


def test_batch_delete_path_also_drains_before_deleting(
    s3gc_module, args_factory, monkeypatch
):
    journal_holder = {}

    class BatchMinio:
        def remove_objects(self, bucket, objects):
            journal_holder["journal"].append("delete-batch")
            return iter(())

    _, _, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [[("a", 1, "t")], [("b", 2, "t")]],
        minio=BatchMinio(),
    )
    journal_holder["journal"] = journal
    s3gc_module["do_use"]()

    assert journal.index("close") < journal.index("delete-batch")


def test_each_sample_is_drained_before_its_own_deletes(
    s3gc_module, args_factory, monkeypatch
):
    _, _, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [[("a", 1, "t")]],
        use_remove_objects=False, samples=2,
    )
    s3gc_module["do_use"]()

    assert journal.count("open") == 2
    for index, event in enumerate(journal):
        if event.startswith("delete:"):
            # The stream most recently opened must already be closed.
            assert journal[:index].count("open") == journal[:index].count("close")


def test_oversized_sample_fails_closed_before_any_delete(
    s3gc_module, args_factory, monkeypatch
):
    blocks = [[("a", 1, "t"), ("b", 2, "t")], [("c", 3, "t")]]
    _, client, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, blocks,
        use_remove_objects=False, max_sample_rows=2,
    )
    with pytest.raises(s3gc_module["UserVisibleError"]) as excinfo:
        s3gc_module["do_use"]()

    message = str(excinfo.value)
    assert "--samples" in message and "--usetotal" in message and "--max-sample-rows" in message
    assert "nothing was deleted from this sample" in message
    assert not [e for e in journal if e.startswith("delete")]
    assert client.inserts == []
    assert journal[-1] == "close"


def test_sample_exactly_at_the_bound_is_deleted(s3gc_module, args_factory, monkeypatch):
    _, client, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [[("a", 1, "t"), ("b", 2, "t")]],
        use_remove_objects=False, max_sample_rows=2,
    )
    s3gc_module["do_use"]()
    assert [e for e in journal if e.startswith("delete:")] == ["delete:a", "delete:b"]


def test_dry_run_is_not_bounded_by_max_sample_rows(s3gc_module, args_factory, monkeypatch, caplog):
    blocks = [[("a", 10, "t"), ("b", 20, "t")], [("c", 30, "t")]]
    _, client, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, blocks, dryrun_flag=True, max_sample_rows=1,
    )
    with caplog.at_level("INFO", logger="s3gc_test"):
        s3gc_module["do_use"]()

    assert "3 objects of total size 60" in caplog.text
    assert journal == ["open", "block", "block", "close"]


@pytest.mark.parametrize("overrides", [{"max_sample_rows": 0}, {"delete_concurrency": 0}])
def test_invalid_delete_limits_are_rejected_before_any_delete(
    s3gc_module, args_factory, monkeypatch, overrides
):
    _, client, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [[("a", 1, "t")]],
        use_remove_objects=False, **overrides,
    )
    with pytest.raises(ValueError, match="positive integer"):
        s3gc_module["do_use"]()
    assert not [e for e in journal if e.startswith("delete")]
    assert journal == []


def test_new_options_have_safe_defaults_and_env_names(monkeypatch):
    module = _load_with_env(monkeypatch)
    # 8, not 1: GCS deletes one object per request, and one thread takes
    # most of a day for a million objects.
    assert module["args"].delete_concurrency == 8
    assert module["args"].max_sample_rows == 2000000
    # An explicit value, including 1, still wins over the default.
    module = _load_with_env(monkeypatch, S3GC_DELETE_CONCURRENCY="1")
    assert module["args"].delete_concurrency == 1
    module = _load_with_env(
        monkeypatch, S3GC_DELETE_CONCURRENCY="8", S3GC_MAX_SAMPLE_ROWS="500"
    )
    assert module["args"].delete_concurrency == 8
    assert module["args"].max_sample_rows == 500


def test_new_options_accept_dashed_cli_spellings(monkeypatch):
    import runpy

    root = Path(__file__).resolve().parents[1]
    monkeypatch.setattr(
        sys, "argv",
        [str(root / "s3gc.py"), "--delete-concurrency", "4", "--max-sample-rows", "9"],
    )
    module = runpy.run_path(str(root / "s3gc.py"), run_name="s3gc_test")
    assert module["args"].delete_concurrency == 4
    assert module["args"].max_sample_rows == 9


def test_batch_delete_starts_no_threads_at_the_default_concurrency(
    s3gc_module, args_factory, monkeypatch
):
    """DeleteObjects already sends 1000 keys per request; the threads are only
    for the per-object path, so the default must not reach AWS."""

    def no_threads(*args, **kwargs):
        raise AssertionError("batch delete must not start delete threads")

    journal = []
    minio = ScriptedMinio([[]], journal)
    namespace, client, _ = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [[("a", 1, "t"), ("b", 2, "t")]],
        minio=minio, use_remove_objects=True, delete_concurrency=8,
    )
    monkeypatch.setitem(namespace, "Thread", no_threads)
    s3gc_module["do_use"]()

    assert minio.requests == [["a", "b"]]
    assert [r[0] for r in client.inserts[0][1]] == ["a", "b"]


def test_concurrent_deletes_overlap_and_checkpoint_once_per_batch(
    s3gc_module, args_factory, monkeypatch
):
    import threading

    # Four calls can only complete if four run at the same time.
    barrier = threading.Barrier(4, timeout=5)

    class ParallelMinio:
        def __init__(self):
            self.threads = set()

        def remove_object(self, bucket, name):
            self.threads.add(threading.get_ident())
            barrier.wait()

    minio = ParallelMinio()
    rows = [(f"o{i}", i, "t") for i in range(4)]
    _, client, _ = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [rows], minio=minio,
        use_remove_objects=False, delete_concurrency=4, deletebatchsize=4,
    )
    s3gc_module["do_use"]()

    assert len(minio.threads) == 4
    assert len(client.inserts) == 1
    assert [r[0] for r in client.inserts[0][1]] == ["o0", "o1", "o2", "o3"]


def test_concurrent_delete_failure_checkpoints_successes_then_raises(
    s3gc_module, args_factory, monkeypatch
):
    rows = [(f"o{i}", i, "t") for i in range(4)]
    _, client, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [rows],
        minio=JournalObjectMinio([], fail={"o1"}),
        use_remove_objects=False, delete_concurrency=3, deletebatchsize=10,
    )
    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    assert len(client.inserts) == 1
    assert sorted(r[0] for r in client.inserts[0][1]) == ["o0", "o2", "o3"]


def test_concurrent_delete_stops_after_a_failed_batch(s3gc_module, args_factory, monkeypatch):
    """A failed batch must raise before the next batch is deleted."""
    rows = [(f"o{i}", i, "t") for i in range(4)]
    seen = []

    class Minio:
        def remove_object(self, bucket, name):
            seen.append(name)
            if name == "o0":
                raise RuntimeError("boom")

    _journal_setup(
        s3gc_module, args_factory, monkeypatch, [rows], minio=Minio(),
        use_remove_objects=False, delete_concurrency=2, deletebatchsize=2,
    )
    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()
    assert sorted(seen) == ["o0", "o1"]


def test_s3_pool_is_at_least_as_large_as_the_delete_concurrency(
    s3gc_module, args_factory, monkeypatch
):
    namespace = s3gc_module["connect_to_s3"].__globals__
    captured = {}
    monkeypatch.setitem(namespace, "Minio", lambda endpoint, **kw: captured.update(kw) or object())
    monkeypatch.setitem(
        namespace, "args",
        args_factory(s3auth="iam", s3ip="s3.eu-central-1.amazonaws.com", s3port=443,
                     s3secure_flag=True, s3sslcertfile="", s3_connect_timeout=15,
                     s3_read_timeout=120, s3_retries=3, delete_concurrency=32),
    )
    s3gc_module["connect_to_s3"]()
    assert captured["http_client"].connection_pool_kw["maxsize"] >= 32


def _render(tmp_path, replacement=None, extra=""):
    source = (ROOT / "deploy/kubernetes/example.env").read_text()
    if replacement:
        source = source.replace(*replacement)
    path = tmp_path / "run.env"
    path.write_text(source + extra)
    return subprocess.run(
        [sys.executable, str(ROOT / "deploy/kubernetes/render.py"), path],
        capture_output=True, text=True, check=False,
    )


def test_renderer_omits_unset_delete_concurrency_and_max_sample_rows(tmp_path):
    result = _render(tmp_path)
    assert result.returncode == 0
    assert "S3GC_DELETE_CONCURRENCY" not in result.stdout
    assert "S3GC_MAX_SAMPLE_ROWS" not in result.stdout


def test_renderer_keeps_configured_delete_concurrency_and_max_sample_rows(tmp_path):
    result = _render(tmp_path, extra="\nDELETE_CONCURRENCY=16\nMAX_SAMPLE_ROWS=900000\n")
    assert result.returncode == 0
    assert "S3GC_DELETE_CONCURRENCY" in result.stdout and '"16"' in result.stdout
    assert "S3GC_MAX_SAMPLE_ROWS" in result.stdout and '"900000"' in result.stdout


@pytest.mark.parametrize("key", ["DELETE_CONCURRENCY", "MAX_SAMPLE_ROWS"])
@pytest.mark.parametrize("value", ["0", "-1", "many", "1.5"])
def test_renderer_rejects_invalid_delete_limits(tmp_path, key, value):
    result = _render(tmp_path, extra=f"\n{key}={value}\n")
    assert result.returncode == 64
    assert f"{key} must be a positive integer when set" in result.stderr


# A missing key is a failure on the per-object path, as in v0.9.0. GCS answers
# DELETE of a missing key with S3Error NoSuchKey (AWS returns 204). Tolerating
# it safely needs the inventory bound to its bucket (see TODO.md).


def _s3_error(s3gc_module, code):
    return s3gc_module["S3Error"](None, code, "gone", "res", "req", "host")


class MissingKeyMinio:
    def __init__(self, missing, error):
        self.missing = set(missing)
        self.error = error

    def remove_object(self, bucket, name):
        if name in self.missing:
            raise self.error


@pytest.mark.parametrize("concurrency", [1, 3])
@pytest.mark.parametrize("code", ["NoSuchKey", "AccessDenied"])
def test_s3_errors_including_no_such_key_fail_the_batch(
    s3gc_module, args_factory, monkeypatch, concurrency, code
):
    rows = [("o0", 1, "t"), ("o1", 2, "t"), ("o2", 3, "t")]
    minio = MissingKeyMinio({"o1"}, _s3_error(s3gc_module, code))
    _, client, _ = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [rows], minio=minio,
        use_remove_objects=False, delete_concurrency=concurrency,
    )
    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()
    assert sorted(r[0] for r in client.inserts[0][1]) == ["o0", "o2"]


# Codex review blockers: thread-start failure, s3path guard, per-row bound.


class RecordingMinio:
    def __init__(self):
        self.removed = []

    def remove_object(self, bucket, name):
        self.removed.append(name)

    def remove_objects(self, bucket, objects):
        self.removed.extend(obj.name for obj in objects)
        return iter(())


def test_thread_start_failure_checkpoints_only_what_the_started_worker_deleted(
    s3gc_module, args_factory, monkeypatch
):
    """Scheduling-independent: the second start fails only after the first
    worker has claimed its row, and the worker finishes only after the failure.
    """
    import threading

    rows = [(f"o{i}", i, "t") for i in range(5)]
    claimed = threading.Event()  # set inside the first worker's delete
    start_failed = threading.Event()
    deleted = []

    class Minio:
        def remove_object(self, bucket, name):
            deleted.append(name)
            claimed.set()
            assert start_failed.wait(5)

    class FlakyThread(threading.Thread):
        starts = 0

        def start(self):
            FlakyThread.starts += 1
            if FlakyThread.starts == 2:
                assert claimed.wait(5)
                start_failed.set()
                raise RuntimeError("can't start new thread")
            super().start()

    namespace, client, _ = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [rows], minio=Minio(),
        use_remove_objects=False, delete_concurrency=4,
    )
    monkeypatch.setitem(namespace, "Thread", FlakyThread)
    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    # The contract: every delete that ran is tombstoned, and nothing else is.
    # How many rows the started worker takes before the caller sets stop is
    # scheduling-dependent (it may take o1.. between start_failed and stop),
    # so assert the invariant rather than an exact count.
    assert deleted and deleted[0] == "o0"
    assert sorted(r[0] for r in client.inserts[0][1]) == sorted(deleted)
    assert len(client.inserts) == 1


@pytest.mark.parametrize("batch_path", [True, False])
def test_row_outside_s3path_fails_closed_on_both_delete_paths(
    s3gc_module, args_factory, monkeypatch, batch_path
):
    rows = [("data/a", 1, "t"), ("other/b", 2, "t")]
    minio = RecordingMinio()
    _, client, _ = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [rows], minio=minio,
        use_remove_objects=batch_path, s3path="data/",
    )
    with pytest.raises(s3gc_module["UserVisibleError"], match="s3path.*nothing was deleted from this sample"):
        s3gc_module["do_use"]()
    assert minio.removed == [] and client.inserts == []


def test_sample_bound_is_checked_per_row(s3gc_module, args_factory, monkeypatch):
    consumed = []

    def block():
        for i in range(1000):
            consumed.append(i)
            yield (f"o{i}", 1, "t")

    _, client, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [block()],
        use_remove_objects=False, max_sample_rows=1,
    )
    with pytest.raises(s3gc_module["UserVisibleError"]):
        s3gc_module["do_use"]()
    assert len(consumed) <= 2
    assert not [e for e in journal if e.startswith("delete")]


@pytest.mark.parametrize("batch_path", [True, False])
def test_stream_failure_mid_drain_deletes_and_tombstones_nothing(
    s3gc_module, args_factory, monkeypatch, batch_path
):
    class ConnectionDropped(RuntimeError):
        pass

    def dropping_block_stream():
        yield [("a", 1, "t"), ("b", 2, "t")]
        raise ConnectionDropped("stream aborted")

    class DroppingCH(FakeCH):
        def query_row_block_stream(self, query):
            class Stream:
                def __enter__(self):
                    return dropping_block_stream()

                def __exit__(self, *exc):
                    return False

            return Stream()

    minio = RecordingMinio()
    client = DroppingCH()
    namespace = s3gc_module["do_use"].__globals__
    monkeypatch.setitem(namespace, "args", args_factory(use_remove_objects=batch_path))
    monkeypatch.setitem(namespace, "ch_client", client)
    monkeypatch.setitem(namespace, "ch_writer", client)
    monkeypatch.setitem(namespace, "minio_client", minio)

    with pytest.raises(ConnectionDropped):
        s3gc_module["do_use"]()
    assert minio.removed == [] and client.inserts == []


# ---------------------------------------------------------------------------
# Machine-readable run summary.
#
# Problem: a program that schedules s3gc had to parse log messages to learn
# what a run found, and the request counts were not recorded anywhere.
# Acceptance criteria: see the spec commit. In short, one JSON line on stdout
# and the same JSON in a `summary` run-log row, with counters per phase.
# ---------------------------------------------------------------------------


def _collect_setup(s3gc_module, args_factory, monkeypatch, objects, **overrides):
    namespace = s3gc_module["do_collect"].__globals__

    class Minio:
        def list_objects(self, bucket, prefix, recursive, start_after):
            return iter(objects)

    values = dict(age=24, collectbatchsize=1000, total=None, collectafter="",
                  s3path="", createdatabase_flag=False, drop_collecttable_flag=False,
                  samples=4)
    values.update(overrides)
    monkeypatch.setitem(namespace, "args", args_factory(**values))
    monkeypatch.setitem(namespace, "minio_client", Minio())
    monkeypatch.setitem(namespace, "ch_client", RecordingCH())
    monkeypatch.setitem(namespace, "ch_writer", RecordingCH())
    monkeypatch.setitem(namespace, "tname", "`aux`")
    monkeypatch.setitem(namespace, "run_stats", {})
    return namespace


def _s3_object(name, size, age_hours):
    import datetime

    return types.SimpleNamespace(
        object_name=name,
        size=size,
        last_modified=datetime.datetime.now(datetime.timezone.utc)
        - datetime.timedelta(hours=age_hours),
    )


def test_collect_summary_counts_every_listed_object_and_list_request(
    s3gc_module, args_factory, monkeypatch
):
    """Objects too young for the inventory were still listed, and still cost a request."""
    objects = [_s3_object(f"old-{i}", 3, 48) for i in range(2000)]
    objects += [_s3_object(f"young-{i}", 5, 1) for i in range(500)]
    namespace = _collect_setup(s3gc_module, args_factory, monkeypatch, objects)

    s3gc_module["do_collect"]()

    assert namespace["run_stats"]["collect"] == {
        "objects_listed": 2500,
        "objects": 2000,
        "bytes": 6000,
        "list_requests": 3,
    }


def test_collect_summary_counts_one_request_for_an_empty_listing(
    s3gc_module, args_factory, monkeypatch
):
    namespace = _collect_setup(s3gc_module, args_factory, monkeypatch, [])

    s3gc_module["do_collect"]()

    assert namespace["run_stats"]["collect"]["objects_listed"] == 0
    assert namespace["run_stats"]["collect"]["list_requests"] == 1


def _use_stats(s3gc_module, args_factory, monkeypatch, blocks, **overrides):
    namespace, client, journal = _journal_setup(
        s3gc_module, args_factory, monkeypatch, blocks, **overrides
    )
    monkeypatch.setitem(namespace, "run_stats", {})
    s3gc_module["do_use"]()
    return namespace["run_stats"]["use"]


def test_dry_run_summary_reports_candidates_and_sends_no_delete(
    s3gc_module, args_factory, monkeypatch
):
    stats = _use_stats(
        s3gc_module, args_factory, monkeypatch,
        [[("a", 1, "t"), ("b", 2, "t")], [("c", 3, "t")]], dryrun_flag=True,
    )

    assert stats["objects"] == 3 and stats["bytes"] == 6
    assert stats["samples"] == 1
    assert stats["delete_requests"] == 0
    assert re.fullmatch(r"[0-9a-f]{16}", stats["digest"])


def test_summary_digest_ignores_order_and_sees_a_changed_size(
    s3gc_module, args_factory, monkeypatch
):
    def digest(blocks):
        return _use_stats(
            s3gc_module, args_factory, monkeypatch, blocks, dryrun_flag=True
        )["digest"]

    first = digest([[("a", 1, "t"), ("b", 2, "t")], [("c", 3, "t")]])
    assert digest([[("c", 3, "t")], [("b", 2, "t"), ("a", 1, "t")]]) == first
    assert digest([[("a", 1, "t"), ("b", 2, "t")], [("c", 4, "t")]]) != first
    assert digest([[("a", 1, "t"), ("b", 2, "t")]]) != first


def test_delete_summary_counts_requests_including_retries(
    s3gc_module, args_factory, monkeypatch
):
    monkeypatch.setitem(s3gc_module["do_use"].__globals__, "_sleep", lambda seconds: None)
    minio = ScriptedMinio([[KeyDeleteError("b")], []])
    stats = _use_stats(
        s3gc_module, args_factory, monkeypatch,
        [[("a", 1, "t"), ("b", 2, "t")]], minio=minio, use_remove_objects=True,
    )

    assert minio.requests == [["a", "b"], ["b"]]
    assert stats["delete_requests"] == 2
    assert stats["objects"] == 2 and stats["bytes"] == 3


def test_delete_summary_counts_one_request_per_object_without_batch_delete(
    s3gc_module, args_factory, monkeypatch
):
    stats = _use_stats(
        s3gc_module, args_factory, monkeypatch,
        [[("a", 1, "t"), ("b", 2, "t"), ("c", 3, "t")]],
        use_remove_objects=False, delete_concurrency=2,
    )

    assert stats["delete_requests"] == 3
    assert stats["objects"] == 3


def test_delete_digest_covers_only_confirmed_deletions(
    s3gc_module, args_factory, monkeypatch
):
    """The digest must describe what was removed, not what was attempted."""
    dry = _use_stats(
        s3gc_module, args_factory, monkeypatch, [[("a", 1, "t")]], dryrun_flag=True
    )["digest"]

    class NonRetryable(KeyDeleteError):
        def __init__(self, name):
            super().__init__(name, code="AccessDenied")

    namespace, _, _ = _journal_setup(
        s3gc_module, args_factory, monkeypatch, [[("a", 1, "t"), ("b", 2, "t")]],
        minio=ScriptedMinio([[NonRetryable("b")]]), use_remove_objects=True,
    )
    monkeypatch.setitem(namespace, "run_stats", {})
    with pytest.raises(s3gc_module["S3DeletionError"]):
        s3gc_module["do_use"]()

    # The run failed, so no summary is emitted, but the counters are honest.
    assert namespace["run_stats"]["use"]["digest"] == dry
    assert namespace["run_stats"]["use"]["objects"] == 1


def _emit(s3gc_module, args_factory, monkeypatch, capsys, stats, **overrides):
    writer = RecordingCH()
    namespace = _enable_run_log(s3gc_module, monkeypatch, writer)
    values = dict(s3bucket="the-bucket", s3path="pre/fix/", s3diskname="s3",
                  clustername="prod", dryrun_flag=True, usecollected_flag=True,
                  collectonly_flag=False, age=24, useage=24)
    values.update(overrides)
    monkeypatch.setitem(namespace, "args", args_factory(**values))
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")
    monkeypatch.setitem(namespace, "run_stats", stats)
    capsys.readouterr()
    s3gc_module["emit_summary"]()
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    rows = [dict(zip(s3gc_module["RUN_LOG_COLUMNS"], row))
            for _, inserted, _ in writer.inserts for row in inserted]
    return lines, rows


def test_summary_is_one_json_line_and_the_same_json_in_the_run_log(
    s3gc_module, args_factory, monkeypatch, capsys
):
    import json

    monkeypatch.setenv("S3GC_IMAGE", "registry.example/s3gc@sha256:" + "a" * 64)
    use = {"objects": 7, "bytes": 70, "samples": 4, "delete_requests": 0, "digest": "0" * 16}
    lines, rows = _emit(s3gc_module, args_factory, monkeypatch, capsys, {"use": use})

    assert len(lines) == 1
    summary = json.loads(lines[0])
    assert summary["type"] == "s3gc-summary"
    assert summary["run_id"] == "test-run"
    assert summary["phase"] == "dry-run" and summary["dry_run"] is True
    assert summary["s3bucket"] == "the-bucket" and summary["s3path"] == "pre/fix/"
    assert summary["s3diskname"] == "s3" and summary["clustername"] == "prod"
    assert summary["age_hours"] == 24 and summary["useage_hours"] == 24
    assert summary["version"] == s3gc_module["__version__"]
    assert summary["image"] == "registry.example/s3gc@sha256:" + "a" * 64
    assert isinstance(summary["elapsed_seconds"], (int, float))
    assert summary["use"] == use

    assert [row["event"] for row in rows] == ["summary"]
    assert rows[0]["message"] == lines[0]
    assert rows[0]["objects"] == 7 and rows[0]["bytes"] == 70


def test_summary_carries_no_credentials(s3gc_module, args_factory, monkeypatch, capsys):
    secrets = dict(chpass="ch-pass-1", s3accesskey="AKIAEXAMPLE1",
                   s3secretkey="secret-key-2", s3sessiontoken="token-3")
    lines, rows = _emit(
        s3gc_module, args_factory, monkeypatch, capsys,
        {"collect": {"objects_listed": 1, "objects": 1, "bytes": 1, "list_requests": 1}},
        collectonly_flag=True, usecollected_flag=False, dryrun_flag=False, **secrets,
    )

    for secret in secrets.values():
        assert secret not in lines[0]
        assert secret not in rows[0]["message"]


def test_summary_is_printed_when_the_run_log_is_disabled(
    s3gc_module, args_factory, monkeypatch, capsys
):
    import json

    namespace = s3gc_module["emit_summary"].__globals__
    monkeypatch.setitem(namespace, "run_log_enabled", False)
    monkeypatch.setitem(namespace, "run_id", "")
    monkeypatch.setitem(namespace, "run_stats", {})
    monkeypatch.setitem(
        namespace, "args",
        args_factory(runid="job-9", dryrun_flag=True, usecollected_flag=True,
                     collectonly_flag=False, age=0),
    )
    capsys.readouterr()
    s3gc_module["emit_summary"]()

    summary = json.loads(capsys.readouterr().out.strip())
    assert summary["run_id"] == "job-9"


def _main_with_stubs(s3gc_module, args_factory, monkeypatch, do_use):
    namespace = s3gc_module["main"].__globals__
    order = []
    for name in ("connect_to_ch", "preflight_database_replicas", "init_run_log",
                 "connect_to_s3", "do_collect"):
        monkeypatch.setitem(namespace, name, lambda name=name: order.append(name))
    monkeypatch.setitem(namespace, "do_use", do_use)
    monkeypatch.setitem(namespace, "emit_summary", lambda: order.append("summary"))
    monkeypatch.setitem(
        namespace, "run_log", lambda event, *a, **k: order.append(f"log:{event}")
    )
    monkeypatch.setitem(namespace, "graceful_exit", lambda: order.append("exit"))
    monkeypatch.setitem(
        namespace, "args",
        args_factory(usecollected_flag=True, collectonly_flag=False, dryrun_flag=True,
                     debug_flag=False),
    )
    return order


def test_main_writes_the_summary_before_the_finish_row(
    s3gc_module, args_factory, monkeypatch
):
    order = _main_with_stubs(s3gc_module, args_factory, monkeypatch, lambda: None)

    s3gc_module["main"]()

    assert order[-4:] == ["log:start", "summary", "log:finish", "exit"]


def test_main_writes_no_summary_for_a_failed_run(s3gc_module, args_factory, monkeypatch):
    def failing_use():
        raise s3gc_module["UserVisibleError"]("boom")

    order = _main_with_stubs(s3gc_module, args_factory, monkeypatch, failing_use)

    with pytest.raises(SystemExit):
        s3gc_module["main"]()

    assert "summary" not in order
    assert order[-1] == "log:error"


def test_version_matches_the_newest_changelog_release(s3gc_module):
    released = re.search(
        r"(?m)^## \[(\d+\.\d+\.\d+)\]", (ROOT / "CHANGELOG.md").read_text()
    ).group(1)

    assert s3gc_module["__version__"] == released


def test_renderer_passes_the_pinned_image_to_the_job(tmp_path):
    result = _render(tmp_path)

    assert result.returncode == 0, result.stderr
    image = re.search(r"(?m)^IMAGE=(.*)$", (ROOT / "deploy/kubernetes/example.env").read_text()).group(1)
    assert "- name: S3GC_IMAGE" in result.stdout
    assert f'value: "{image}"' in result.stdout


def test_interactive_delete_with_nothing_to_do_still_writes_a_summary(
    s3gc_module, args_factory, monkeypatch, capsys
):
    """Zero candidates is a completed run with a result, not a missing one."""
    import json

    namespace = s3gc_module["do_use"].__globals__

    class NothingToDoCH(RecordingCH):
        def query(self, query):
            if "COUNT(1), SUM(size)" in query:
                return types.SimpleNamespace(result_rows=[(0, None)])
            return super().query(query)

    writer = RecordingCH()
    monkeypatch.setitem(
        namespace, "args",
        args_factory(interactive_flag=True, dryrun_flag=False, usecollected_flag=True,
                     collectonly_flag=False, samples=4),
    )
    monkeypatch.setitem(namespace, "ch_client", NothingToDoCH())
    monkeypatch.setitem(namespace, "ch_writer", writer)
    monkeypatch.setitem(namespace, "run_log_enabled", True)
    monkeypatch.setitem(namespace, "run_id", "test-run")
    monkeypatch.setitem(namespace, "log_tname", "`aux_log`")
    monkeypatch.setitem(namespace, "run_stats", {})
    monkeypatch.setattr(os, "isatty", lambda fd: True)
    monkeypatch.setattr(sys.stdout, "fileno", lambda: 1, raising=False)
    monkeypatch.setattr(sys.stdin, "fileno", lambda: 0, raising=False)

    def stop():
        raise SystemExit(0)

    monkeypatch.setitem(namespace, "graceful_exit", stop)
    capsys.readouterr()

    with pytest.raises(SystemExit):
        s3gc_module["do_use"]()

    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    assert len(lines) == 1
    summary = json.loads(lines[0])
    assert summary["use"] == {
        "objects": 0, "bytes": 0, "samples": 4, "delete_requests": 0, "digest": "0" * 16,
    }
    events = [row[3] for _, rows, _ in writer.inserts for row in rows]
    assert events == ["summary", "finish"]
