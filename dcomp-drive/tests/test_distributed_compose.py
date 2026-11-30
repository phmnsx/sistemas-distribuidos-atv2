"""Smoke/resilience test against a disposable, real Docker Compose cluster.

Run explicitly: RUN_DISTRIBUTED_TESTS=1 python -m pytest -m distributed -v
"""
import copy
import hashlib
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
import shutil
import statistics
import subprocess
import time
import uuid
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = ROOT / "docker-compose.yml"
ENABLED = os.getenv("RUN_DISTRIBUTED_TESTS") == "1"
pytestmark = [pytest.mark.distributed, pytest.mark.skipif(
    not ENABLED, reason="ative com RUN_DISTRIBUTED_TESTS=1 para usar Docker real"
)]


def _run(args, *, check=True, timeout=60, **kwargs):
    return subprocess.run(args, cwd=ROOT, text=True, capture_output=True,
                          check=check, timeout=timeout, **kwargs)


class DisposableCluster:
    def __init__(self, tmp_path):
        self.project = f"dfs-it-{uuid.uuid4().hex[:10]}"
        self.root = tmp_path / self.project
        self.root.mkdir()
        self.compose_file = self.root / "compose.json"
        self._make_isolated_compose()
        self.base = ["docker", "compose", "--profile", "ha", "-p", self.project,
                     "-f", str(self.compose_file)]
        self.started = False
        self.last_controller = None

    def _make_isolated_compose(self):
        # Resolve the source compose first, then relocate every host bind. The test
        # gets its own named volume, container names, network, and data directories.
        result = _run(["docker", "compose", "-f", str(COMPOSE_FILE), "--profile", "ha",
                       "config", "--format", "json"])
        config = json.loads(result.stdout)
        config["name"] = self.project
        config.get("networks", {}).get("default", {}).pop("name", None)
        config["volumes"]["pg_data"].pop("name", None)
        for name, service in config["services"].items():
            service["container_name"] = f"{self.project}-{name}"
            service.pop("ports", None)  # no host port collisions or host exposure
            if name.startswith("storage-node-"):
                service["environment"]["ZK_HOSTS"] = "zookeeper:2181"
                for volume in service.get("volumes", []):
                    volume["source"] = str(self.root / name)
            elif name == "zookeeper":
                for volume in service.get("volumes", []):
                    volume["source"] = str(self.root / "zookeeper" / Path(volume["target"]).name)
            if name in ("controller", "controller2"):
                service["environment"].update({
                    "SUSPECT_AFTER_S": "300", "DEAD_AFTER_S": "600",
                    "MEMBERSHIP_INTERVAL_S": "1", "REPLICATION_INTERVAL_S": "1",
                    "REPLICATION_FACTOR": "2", "ALLOW_PARTIAL_WRITES": "true",
                    "WRITE_LEASE_S": "300",
                })
            if name.startswith("storage-node-"):
                # Keep the periodic scrub out of the explicit read-corruption case.
                service["environment"]["SCRUB_INTERVAL"] = "300"
        late_node = copy.deepcopy(config["services"]["storage-node-5"])
        late_node["container_name"] = f"{self.project}-storage-node-6"
        late_node["profiles"] = ["late-node"]
        late_node["command"] = [
            "python", "-m", "src.storage.integrity_node", "--id", "node6",
            "--host", "storage-node-6", "--port", "5560", "--storage-path", "/data_blocks",
        ]
        late_node["volumes"][0]["source"] = str(self.root / "storage-node-6")
        if late_node.get("healthcheck"):
            late_node["healthcheck"]["test"][-1] = late_node["healthcheck"]["test"][-1].replace("5559", "5560")
        config["services"]["storage-node-6"] = late_node
        self.compose_file.write_text(json.dumps(config), encoding="utf-8")

    def compose(self, *args, check=True, timeout=60):
        return _run([*self.base, *args], check=check, timeout=timeout)

    def set_scrub_interval(self, service, seconds):
        config = json.loads(self.compose_file.read_text(encoding="utf-8"))
        config["services"][service]["environment"]["SCRUB_INTERVAL"] = str(seconds)
        self.compose_file.write_text(json.dumps(config), encoding="utf-8")
        self.compose("up", "-d", "--force-recreate", service, timeout=90)

    def reconfigure_controllers(self, *, replication_factor, allow_partial, lease_s):
        config = json.loads(self.compose_file.read_text(encoding="utf-8"))
        for service in ("controller", "controller2"):
            config["services"][service]["environment"].update({
                "REPLICATION_FACTOR": str(replication_factor),
                "ALLOW_PARTIAL_WRITES": str(allow_partial).lower(),
                "WRITE_LEASE_S": str(lease_s),
            })
        self.compose_file.write_text(json.dumps(config), encoding="utf-8")
        self.compose("up", "-d", "--force-recreate", "controller", "controller2", timeout=120)

    def start(self):
        self.started = True
        self.compose("up", "-d", "--build", timeout=600)

    def exec(self, service, *args, check=True, timeout=20):
        return self.compose("exec", "-T", service, *args, check=check, timeout=timeout)

    def cli(self, *args, timeout=15):
        # Either controller may be leader. Commands on the follower time out, so
        # try both and return the first successful RPC response.
        errors = []
        order = [self.last_controller] if self.last_controller else []
        order += [service for service in ("controller", "controller2") if service not in order]
        for service in order:
            result = self.exec(service, "python", "-m", "src.client.cli",
                               "--log-file", "/dev/null", *args,
                               check=False, timeout=timeout)
            if result.returncode == 0:
                self.last_controller = service
                return result
            errors.append(f"{service}: {result.stderr.strip()} {result.stdout.strip()}")
        raise AssertionError("nenhum controlador respondeu como líder: " + " | ".join(errors))

    def rpc(self, action, payload, service=None):
        request = {"req_id": str(uuid.uuid4()), "action": action, **payload}
        script = (
            "import json,sys,uuid,zmq; "
            "req=json.loads(sys.argv[1]); ctx=zmq.Context(); s=ctx.socket(zmq.DEALER); "
            "s.setsockopt(zmq.IDENTITY,str(uuid.uuid4()).encode()); "
            "s.setsockopt(zmq.RCVTIMEO,10000); s.setsockopt(zmq.LINGER,0); "
            "s.connect('tcp://localhost:5000'); s.send_multipart([b'',json.dumps(req).encode()]); "
            "print(s.recv_multipart()[-1].decode()); s.close(); ctx.term()"
        )
        result = self.exec(service or self.last_controller, "python", "-c", script,
                           json.dumps(request), timeout=15)
        return json.loads(result.stdout)

    def cli_result(self, *args, timeout=20):
        return self.exec(self.last_controller, "python", "-m", "src.client.cli",
                         "--log-file", "/dev/null", *args, check=False, timeout=timeout)

    def wait_until(self, predicate, timeout=60, description="condição"):
        end = time.monotonic() + timeout
        last = None
        while time.monotonic() < end:
            try:
                last = predicate()
                if last:
                    return last
            except (AssertionError, subprocess.SubprocessError, json.JSONDecodeError) as error:
                last = error
            time.sleep(1)
        raise AssertionError(
            f"timeout aguardando {description}; última observação: {last}\n{self.diagnostics()}"
        )

    def status_text(self):
        return self.cli("status").stdout

    def health(self, service):
        result = _run(["docker", "inspect", "--format",
                       "{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}",
                       f"{self.project}-{service}"], check=False)
        return result.stdout.strip()

    def diagnostics(self):
        output = []
        for args in (("ps", "-a"), ("logs", "--no-color", "--tail", "100")):
            result = self.compose(*args, check=False, timeout=30)
            output.append(f"$ {' '.join(args)}\n{result.stdout}\n{result.stderr}")
        return "\n".join(output)

    def close(self):
        if self.started:
            # Storage containers run as root; restore ownership so pytest can
            # remove only this run's temporary bind-mounted directories.
            owner = f"{os.getuid()}:{os.getgid()}"
            for service in (f"storage-node-{i}" for i in range(1, 7)):
                self.compose("run", "--rm", "--no-deps", "--entrypoint", "sh",
                             service, "-c", f"chown -R {owner} /data_blocks",
                             check=False, timeout=30)
            # Safe: this project name and all its resources were generated above.
            self.compose("--profile", "late-node", "down", "-v", "--rmi", "local",
                         "--remove-orphans", check=False, timeout=120)


@pytest.fixture(scope="module")
def cluster(tmp_path_factory):
    if not shutil.which("docker"):
        pytest.skip("Docker CLI indisponível")
    tmp_path = tmp_path_factory.mktemp("distributed-compose")
    instance = DisposableCluster(tmp_path)
    try:
        instance.start()
        yield instance
    except Exception as error:
        pytest.fail(f"falha no cluster descartável: {error}\n{instance.diagnostics()}")
    finally:
        instance.close()


def test_compose_integration_and_node_recovery(cluster, tmp_path, record_property):
    """INF-01/02/05, E2E-01 and node/controller recovery with PostgreSQL persistence."""
    cluster.wait_until(
        lambda: "node1:" in cluster.status_text() and "node5:" in cluster.status_text(),
        timeout=100, description="os cinco nós registrados e controlador pronto",
    )
    status = cluster.status_text()
    assert all(f"node{i}: VIVO" in status for i in range(1, 6)), status
    services = ["zookeeper", "postgres", "controller", "controller2",
                *(f"storage-node-{i}" for i in range(1, 6))]
    cluster.wait_until(lambda: all(cluster.health(service) == "healthy" for service in services),
                       timeout=90, description="healthchecks dos serviços base")

    source = tmp_path / "input.bin"
    payload = bytes((i * 37 + 11) % 256 for i in range(2 * 1024 * 1024 + 137))
    source.write_bytes(payload)
    remote = f"/it-{uuid.uuid4().hex}/roundtrip.bin"
    directory = remote.rsplit("/", 1)[0]
    cluster.cli("mkdir", directory)
    for service in ("controller", "controller2"):
        cluster.exec(service, "mkdir", "-p", "/tmp/dfs-it")
        cluster.compose("cp", str(source), f"{service}:/tmp/dfs-it/input.bin")
    cluster.cli("--chunk-mb", "1", "put", "/tmp/dfs-it/input.bin", remote)

    stat = cluster.cli("stat", remote).stdout
    assert "estado de replicação: INTEGRO" in stat, stat
    replica_nodes = set()
    replicas_per_block = []
    for line in stat.splitlines():
        if line.startswith("    ") and ":" in line:
            nodes = line.split(":", 1)[1].strip().split(", ")
            replicas_per_block.append(nodes)
            replica_nodes.update(nodes)
    assert len(replicas_per_block) >= 2, stat
    assert all(len(nodes) == 2 and len(set(nodes)) == 2 for nodes in replicas_per_block), stat
    assert len(replica_nodes) >= 2, stat

    cluster.cli("get", remote, "/tmp/dfs-it/output.bin")
    destination = tmp_path / "output.bin"
    cluster.compose("cp", f"{cluster.last_controller}:/tmp/dfs-it/output.bin", str(destination))
    assert destination.read_bytes() == payload
    expected_hash = hashlib.sha256(payload).hexdigest()
    assert hashlib.sha256(destination.read_bytes()).hexdigest() == expected_hash

    # Concurrent clients upload/download distinct paths; retain timings as test properties.
    active_controller = cluster.last_controller
    concurrent_script = f"""\nimport hashlib, json, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from src.client.crypto import CryptoManager
from src.client.pipeline import DFSClient

def work(i):
    client = DFSClient('tcp://localhost:5000', CryptoManager(None), chunk_size=1048576)
    remote = f'{directory}/parallel-{{i}}.bin'
    output = f'/tmp/dfs-it/parallel-{{i}}.out'
    started = time.monotonic()
    client.put_file('/tmp/dfs-it/input.bin', remote)
    client.get_file(remote, output)
    assert hashlib.sha256(Path(output).read_bytes()).digest() == hashlib.sha256(Path('/tmp/dfs-it/input.bin').read_bytes()).digest()
    client.ctx.term()
    return time.monotonic() - started

with ThreadPoolExecutor(max_workers=3) as pool:
    print(json.dumps(list(pool.map(work, range(3)))))
"""
    concurrent = cluster.exec(active_controller, "python", "-c", concurrent_script, timeout=120)
    timings = sorted(json.loads(concurrent.stdout))
    assert len(timings) == 3 and all(value > 0 for value in timings)
    record_property("concurrent_transfers", len(timings))
    record_property("concurrent_transfer_p50_s", timings[1])
    record_property("concurrent_transfer_max_s", timings[-1])

    # Empty and exact/over-boundary files exercise the client's chunk loop edges.
    for service in ("controller", "controller2"):
        cluster.exec(service, "python", "-c",
                     "from pathlib import Path; p=Path('/tmp/dfs-it'); "
                     "(p/'empty.bin').write_bytes(b''); "
                     "(p/'exact.bin').write_bytes(b'x'*1048576); "
                     "(p/'over.bin').write_bytes(b'y'*1048577)")
    edge_paths = {}
    for local_name in ("empty.bin", "exact.bin", "over.bin"):
        path = f"{directory}/{local_name}"
        edge_paths[local_name] = path
        cluster.cli("--chunk-mb", "1", "put", f"/tmp/dfs-it/{local_name}", path)
    assert "  blocos: 0" in cluster.cli("stat", edge_paths["empty.bin"]).stdout
    assert "  blocos: 1" in cluster.cli("stat", edge_paths["exact.bin"]).stdout
    assert "  blocos: 2" in cluster.cli("stat", edge_paths["over.bin"]).stdout
    cluster.cli("get", edge_paths["empty.bin"], "/tmp/dfs-it/empty.out")
    assert cluster.exec(cluster.last_controller, "python", "-c",
                        "from pathlib import Path; assert Path('/tmp/dfs-it/empty.out').read_bytes()==b''").returncode == 0
    for local_name, expected in (("exact.bin", b'x'*1048576), ("over.bin", b'y'*1048577)):
        cluster.cli("get", edge_paths[local_name], f"/tmp/dfs-it/{local_name}.out")
        cluster.compose("cp", f"{cluster.last_controller}:/tmp/dfs-it/{local_name}.out", str(destination))
        assert destination.read_bytes() == expected

    # Directory lifecycle: move a file into a nested directory and back.
    nested = f"{directory}/nested"
    moved = f"{nested}/roundtrip.bin"
    cluster.cli("mkdir", nested)
    cluster.cli("mv", remote, moved)
    assert "roundtrip.bin" in cluster.cli("ls", nested).stdout
    assert "tipo: arquivo" in cluster.cli("stat", moved).stdout
    cluster.cli("mv", moved, remote)
    cluster.cli("rmdir", nested)
    nonempty = cluster.cli_result("rmdir", directory)
    assert nonempty.returncode != 0
    assert "tipo: arquivo" in cluster.cli("stat", remote).stdout

    # An uncommitted write is invisible; abort releases the path for retry.
    abandoned = f"{directory}/aborted.bin"
    init = cluster.rpc("INIT_WRITE", {
        "remote_path": abandoned, "size_bytes": len(payload),
        "file_sha256": expected_hash, "encrypted": False,
    })
    assert init["status"] == "ACK"
    assert "aborted.bin" not in cluster.cli("ls", directory).stdout
    assert cluster.rpc("GET_FILE_METADATA", {"remote_path": abandoned})["status"] == "ERR"
    busy = cluster.cli_result("--chunk-mb", "1", "put", "/tmp/dfs-it/input.bin", abandoned)
    assert busy.returncode != 0 and "sendo gravado por outro cliente" in busy.stdout + busy.stderr
    assert cluster.rpc("ABORT_WRITE", {"file_id": init["file_id"]})["status"] == "ACK"
    cluster.cli("--chunk-mb", "1", "put", "/tmp/dfs-it/input.bin", abandoned)
    cluster.cli("rm", abandoned)

    # Concurrent INIT_WRITE requests for the same path must have one winner.
    contested = f"{directory}/contested.bin"
    payloads = [
        {"remote_path": contested, "size_bytes": 0,
         "file_sha256": hashlib.sha256(b"").hexdigest(), "encrypted": False},
        {"remote_path": contested, "size_bytes": 0,
         "file_sha256": hashlib.sha256(b"").hexdigest(), "encrypted": False},
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        replies = list(pool.map(lambda p: cluster.rpc("INIT_WRITE", p), payloads))
    winners = [reply for reply in replies if reply["status"] == "ACK"]
    assert len(winners) == 1 and sum(reply.get("code") == "BUSY" for reply in replies) == 1
    assert cluster.rpc("ABORT_WRITE", {"file_id": winners[0]["file_id"]})["status"] == "ACK"

    # AES-GCM roundtrip and wrong-key rejection must not leave a partial target.
    key = cluster.cli("keygen").stdout.strip()
    assert len(key) == 64
    encrypted = f"{directory}/encrypted.bin"
    cluster.cli("--key", key, "--chunk-mb", "1", "put", "/tmp/dfs-it/input.bin", encrypted)
    assert "criptografado: sim" in cluster.cli("stat", encrypted).stdout
    cluster.cli("--key", key, "get", encrypted, "/tmp/dfs-it/decrypted.bin")
    cluster.compose("cp", f"{cluster.last_controller}:/tmp/dfs-it/decrypted.bin", str(destination))
    assert destination.read_bytes() == payload
    collision = cluster.cli_result("mv", remote, encrypted)
    assert collision.returncode != 0
    assert "tipo: arquivo" in cluster.cli("stat", remote).stdout
    wrong_key = "0" * 64 if key != "0" * 64 else "1" * 64
    failed_get = cluster.exec(
        cluster.last_controller, "python", "-m", "src.client.cli", "--key", wrong_key,
        "--log-file", "/dev/null", "get", encrypted, "/tmp/dfs-it/wrong-key.bin",
        check=False, timeout=30,
    )
    assert failed_get.returncode != 0
    assert cluster.exec(
        cluster.last_controller, "python", "-c",
        "from pathlib import Path; assert not Path('/tmp/dfs-it/wrong-key.bin').exists()",
    ).returncode == 0

    # Corrupt one first-listed replica: the client must read the good copy and
    # the controller/replicator must restore the configured replica count.
    corrupt_file = f"{directory}/corrupt.bin"
    cluster.cli("put", "/tmp/dfs-it/input.bin", corrupt_file)
    corrupt_stat = cluster.cli("stat", corrupt_file).stdout
    block_line = next(line.strip() for line in corrupt_stat.splitlines()
                      if line.startswith("    ") and ":" in line)
    block_id, holders = block_line.split(":", 1)
    victim = holders.strip().split(", ")[0]
    service = f"storage-node-{int(victim.removeprefix('node'))}"
    cluster.exec(service, "python", "-c",
                 f"from pathlib import Path; p=Path('/data_blocks/{block_id}'); p.write_bytes(p.read_bytes()+b'corrupt')")
    cluster.cli("get", corrupt_file, "/tmp/dfs-it/corruption-recovered.bin", timeout=30)
    cluster.compose("cp", f"{cluster.last_controller}:/tmp/dfs-it/corruption-recovered.bin", str(destination))
    assert destination.read_bytes() == payload
    cluster.wait_until(lambda: "estado de replicação: INTEGRO" in cluster.cli("stat", corrupt_file).stdout,
                       timeout=90, description="re-replicação após corrupção detectada na leitura")

    # Restart a storage service without deleting its isolated bind mount.
    victim = sorted(replica_nodes)[0]
    service = f"storage-node-{int(victim.removeprefix('node'))}"
    cluster.compose("stop", service)
    cluster.wait_until(lambda: f"{victim}: MORTO" in cluster.status_text(),
                       timeout=60, description=f"detecção da queda de {victim}")
    # The surviving replica must still serve the file before repair completes.
    cluster.cli("get", remote, "/tmp/dfs-it/recovered.bin", timeout=30)
    cluster.compose("start", service)
    cluster.wait_until(lambda: f"{victim}: VIVO" in cluster.status_text(),
                       timeout=60, description=f"retorno de {victim}")
    cluster.wait_until(lambda: "estado de replicação: INTEGRO" in cluster.cli("stat", remote).stdout,
                       timeout=90, description="fator de replicação restaurado")

    # Restart PostgreSQL while retaining the project-scoped named volume.
    cluster.compose("restart", "postgres")
    cluster.wait_until(lambda: cluster.cli("stat", remote, timeout=20).returncode == 0,
                       timeout=90, description="controlador reconectado ao PostgreSQL")
    cluster.cli("get", remote, "/tmp/dfs-it/final.bin")
    cluster.compose("cp", f"{cluster.last_controller}:/tmp/dfs-it/final.bin", str(destination))
    assert hashlib.sha256(destination.read_bytes()).hexdigest() == expected_hash

    # Kill the current leader and verify the peer serves the persisted metadata.
    former_leader = cluster.last_controller
    cluster.compose("stop", former_leader)
    cluster.wait_until(
        lambda: bool(cluster.cli("status", timeout=10)) and cluster.last_controller != former_leader,
        timeout=60, description="failover do controlador líder",
    )
    cluster.cli("get", remote, "/tmp/dfs-it/after-failover.bin")
    cluster.compose("cp", f"{cluster.last_controller}:/tmp/dfs-it/after-failover.bin", str(destination))
    assert hashlib.sha256(destination.read_bytes()).hexdigest() == expected_hash
    cluster.compose("start", former_leader)

    # Lease expiry removes an abandoned WRITING inode; strict/partial placement
    # is tested with RF=6 while only the original five storage nodes are active.
    cluster.reconfigure_controllers(replication_factor=6, allow_partial=False, lease_s=5)
    cluster.wait_until(lambda: "node5: VIVO" in cluster.status_text(),
                       timeout=60, description="controladores reconfigurados")
    for service in ("controller", "controller2"):
        cluster.exec(service, "mkdir", "-p", "/tmp/dfs-it")
        cluster.compose("cp", str(source), f"{service}:/tmp/dfs-it/input.bin")
    stale_path = f"{directory}/expired-write.bin"
    stale = cluster.rpc("INIT_WRITE", {
        "remote_path": stale_path, "size_bytes": len(payload),
        "file_sha256": expected_hash, "encrypted": False,
    })
    assert stale["status"] == "ACK"
    time.sleep(6)
    replacement = cluster.rpc("INIT_WRITE", {
        "remote_path": stale_path, "size_bytes": len(payload),
        "file_sha256": expected_hash, "encrypted": False,
    })
    assert replacement["status"] == "ACK" and replacement["file_id"] != stale["file_id"]
    assert cluster.rpc("ABORT_WRITE", {"file_id": replacement["file_id"]})["status"] == "ACK"

    strict_path = f"{directory}/strict-write.bin"
    strict = cluster.cli_result("--chunk-mb", "1", "put", "/tmp/dfs-it/input.bin", strict_path)
    assert strict.returncode != 0
    assert "strict-write.bin" not in cluster.cli("ls", directory).stdout

    cluster.reconfigure_controllers(replication_factor=6, allow_partial=True, lease_s=300)
    cluster.wait_until(lambda: "node5: VIVO" in cluster.status_text(),
                       timeout=60, description="política de escrita parcial ativada")
    for service in ("controller", "controller2"):
        cluster.exec(service, "mkdir", "-p", "/tmp/dfs-it")
        cluster.compose("cp", str(source), f"{service}:/tmp/dfs-it/input.bin")
    cluster.cli("--chunk-mb", "1", "put", "/tmp/dfs-it/input.bin", strict_path)
    assert "estado de replicação: SUBREPLICADO" in cluster.cli("stat", strict_path).stdout

    cluster.compose("--profile", "late-node", "up", "-d", "storage-node-6", timeout=90)
    cluster.wait_until(lambda: "node6: VIVO" in cluster.status_text(),
                       timeout=60, description="novo nó descoberto")
    cluster.wait_until(lambda: "estado de replicação: INTEGRO" in cluster.cli("stat", strict_path).stdout,
                       timeout=90, description="reparação após entrada de node6")

    # Scrubbing an unread corrupted block must quarantine it, notify the leader,
    # and trigger a replacement replica without relying on a client read.
    scrub_stat = cluster.cli("stat", strict_path).stdout
    scrub_line = next(line.strip() for line in scrub_stat.splitlines()
                      if line.startswith("    ") and ":" in line)
    scrub_block, scrub_holders = scrub_line.split(":", 1)
    scrub_node = scrub_holders.strip().split(", ")[0]
    scrub_service = f"storage-node-{int(scrub_node.removeprefix('node'))}"
    cluster.set_scrub_interval(scrub_service, 2)
    cluster.wait_until(lambda: f"{scrub_node}: VIVO" in cluster.status_text(),
                       timeout=60, description=f"re-registro de {scrub_node} com scrubber rápido")
    cluster.exec(scrub_service, "python", "-c",
                 f"from pathlib import Path; p=Path('/data_blocks/{scrub_block}'); p.write_bytes(p.read_bytes()+b'scrub-corruption')")
    cluster.wait_until(
        lambda: cluster.exec(scrub_service, "python", "-c",
                              f"from pathlib import Path; p=Path('/data_blocks/corrupt'); "
                              f"assert any(x.name.startswith('{scrub_block}.') for x in p.iterdir())",
                              check=False).returncode == 0,
        timeout=30, description="quarentena pelo scrubber",
    )
    cluster.wait_until(lambda: "estado de replicação: INTEGRO" in cluster.cli("stat", strict_path).stdout,
                       timeout=90, description="re-replicação reportada pelo scrubber")

    # ZooKeeper brief outage should reconnect sessions and preserve membership.
    cluster.compose("stop", "zookeeper")
    time.sleep(2)
    cluster.compose("start", "zookeeper")
    cluster.wait_until(lambda: cluster.health("zookeeper") == "healthy",
                       timeout=60, description="ZooKeeper saudável após restart")
    cluster.wait_until(lambda: all(f"node{i}: VIVO" in cluster.status_text() for i in range(1, 7)),
                       timeout=60, description="membership restaurado após ZooKeeper")
    cluster.cli("get", strict_path, "/tmp/dfs-it/after-zk-reconnect.bin")

    # Lose every holder of a six-way replicated file; failure must remove output.
    holders = set()
    full_stat = cluster.cli("stat", strict_path).stdout
    for line in full_stat.splitlines():
        if line.startswith("    ") and ":" in line:
            holders.update(line.split(":", 1)[1].strip().split(", "))
    assert len(holders) == 6
    unavailable_services = [f"storage-node-{int(node_id.removeprefix('node'))}" for node_id in holders]
    cluster.compose("stop", *unavailable_services)
    cluster.wait_until(lambda: all(f"{node_id}: MORTO" in cluster.status_text() for node_id in holders),
                       timeout=90, description="todos os nós com réplicas indisponíveis")
    failed_download = cluster.cli_result("get", strict_path, "/tmp/dfs-it/no-replicas.bin", timeout=30)
    assert failed_download.returncode != 0
    assert cluster.exec(cluster.last_controller, "python", "-c",
                        "from pathlib import Path; assert not Path('/tmp/dfs-it/no-replicas.bin').exists()").returncode == 0
    cluster.compose("start", *unavailable_services)
    cluster.wait_until(lambda: all(f"{node_id}: VIVO" in cluster.status_text() for node_id in holders),
                       timeout=90, description="nós e réplicas retornaram")

    # A DB outage rejects the write; after recovery the same path can be retried.
    db_down_path = f"{directory}/postgres-down.bin"
    cluster.compose("stop", "postgres")
    failed_put = cluster.cli_result("--chunk-mb", "1", "put", "/tmp/dfs-it/input.bin", db_down_path)
    assert failed_put.returncode != 0
    cluster.compose("start", "postgres")
    cluster.wait_until(lambda: cluster.health("postgres") == "healthy",
                       timeout=90, description="PostgreSQL recuperado")
    assert "postgres-down.bin" not in cluster.cli("ls", directory).stdout
    cluster.cli("--chunk-mb", "1", "put", "/tmp/dfs-it/input.bin", db_down_path)
    assert "tipo: arquivo" in cluster.cli("stat", db_down_path).stdout

    # Remove only test-created remote objects and verify empty-directory behavior.
    for path in [remote, *edge_paths.values(), encrypted, corrupt_file, strict_path,
                 db_down_path, *(f"{directory}/parallel-{i}.bin" for i in range(3))]:
        cluster.cli("rm", path)
    assert not any(name in cluster.cli("ls", directory).stdout
                   for name in ("roundtrip.bin", "empty.bin", "exact.bin", "over.bin"))
    cluster.cli("rmdir", directory)

    # Make sure test resources really belong to the disposable project.
    listed = cluster.compose("ps", "-a").stdout
    assert cluster.project in listed


def test_distributed_soak(cluster, record_property):
    """Short repeatable soak; extend DFS_SOAK_DURATION_S in scheduled runs."""
    duration = int(os.getenv("DFS_SOAK_DURATION_S", "20"))
    if duration < 1:
        pytest.fail("DFS_SOAK_DURATION_S precisa ser maior que zero")
    payload = b"dcomp-soak" + bytes(range(256)) * 128
    digest = hashlib.sha256(payload).hexdigest()
    source_hex = payload.hex()
    for service in ("controller", "controller2"):
        cluster.exec(service, "python", "-c",
                     f"from pathlib import Path; Path('/tmp/dfs-it/soak.bin').write_bytes(bytes.fromhex('{source_hex}'))")
    directory = f"/soak-{uuid.uuid4().hex}"
    cluster.cli("mkdir", directory)
    timings = []
    failures = 0
    deadline = time.monotonic() + duration
    while time.monotonic() < deadline:
        index = len(timings) + failures
        remote = f"{directory}/item-{index}.bin"
        started = time.monotonic()
        try:
            cluster.cli("put", "/tmp/dfs-it/soak.bin", remote)
            cluster.cli("get", remote, f"/tmp/dfs-it/soak-{index}.out")
            output_hash = cluster.exec(cluster.last_controller, "sha256sum",
                                       f"/tmp/dfs-it/soak-{index}.out").stdout.split()[0]
            assert output_hash == digest
            timings.append(time.monotonic() - started)
        except Exception:
            failures += 1
            raise
    assert timings and failures == 0
    ordered = sorted(timings)
    p95 = ordered[max(0, math.ceil(0.95 * len(ordered)) - 1)]
    record_property("soak_duration_s", duration)
    record_property("soak_operations", len(timings))
    record_property("soak_failures", failures)
    record_property("soak_latency_p50_s", statistics.median(ordered))
    record_property("soak_latency_p95_s", p95)
    for index in range(len(timings)):
        cluster.cli("rm", f"{directory}/item-{index}.bin")
    cluster.cli("rmdir", directory)
