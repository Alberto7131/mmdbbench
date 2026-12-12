"""The container of a served engine of the lifecycle lane, and the kill the harness sends it (design 3.11, "Kill and continue").

A served engine is one container that holds the engine, with one bind-mounted data directory on the same disk as every other engine of the lane (never a volume of
the Docker daemon, which the harness could not size). The client is the worker process (`lifecycle_worker.py`): it holds the connection and nothing else. The fault is
`docker kill --signal KILL <name>` of the container, sent by the harness from outside; the harness then starts the same container again with `docker start`, so the
restart keeps the data directory, the flags, the cpuset, the memory cap and the published port, and the client reconnects (the worker's `open` waits for the server).

The harness kills only the container it started, by its own name, and never uses `docker restart` or `docker stop` for a fault.
"""

import os
import socket
import subprocess
import sys
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
TL = os.path.join(os.path.dirname(HERE), "table_lanes")
if TL not in sys.path:
    sys.path.insert(0, TL)
import table_engines as tl  # noqa: E402

LABEL = tl.LABEL  # the label the driver recognizes as the study's own (`table_driver.foreign_containers`); another one makes the container foreign to a mixed pass
RUN_LABEL_KEY = "mmdb.lifecycle.run"
KILL_ARGS = ("kill", "--signal", "KILL")  # the whole of the fault (design 3.11)
ENDPOINT_ENV = "LIFELANE_ENDPOINT"  # `host:port` of the server, given to the worker that holds the client
EXIT_WAIT_S = 60


def run_label():
    return f"{RUN_LABEL_KEY}={os.environ.get('LIFELANE_RUN_ID', 'manual')}"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class DockerError(RuntimeError):
    pass


class ServedContainer:
    """One served engine's container. `spec` is what the engine class declares (`ServedLife.container`): `image`, `port` (inside the container), `mount` (where the data
    directory goes), `env`, `args` (after the image) and `host_user` (run as the user of the harness, so that the data directory stays ours to read and remove)."""

    def __init__(self, key, spec, data_dir, cpus=None, mem_gb=None, docker=("docker",)):
        self.key, self.spec, self.data_dir, self.cpus, self.mem_gb = key, spec, data_dir, cpus, mem_gb
        self.docker = list(docker)
        self.name = f"mmdb-life-{key}-{uuid.uuid4().hex[:8]}"
        self.port = free_port()
        self.created = False
        self.kills = []  # (name, seconds from the kill to the container being gone), one per kill

    @property
    def endpoint(self):
        return f"127.0.0.1:{self.port}"

    def sh(self, *args, check=True):
        r = subprocess.run([*self.docker, *args], capture_output=True, text=True)
        if check and r.returncode:
            raise DockerError(f"docker {' '.join(args[:2])} failed: {(r.stderr or r.stdout).strip()[:300]}")
        return r

    def run_args(self):
        sp = self.spec
        args = [
            "run",
            "-d",
            "--name",
            self.name,
            *tl.JOB_LABEL,
            "--label",
            LABEL,
            "--label",
            run_label(),
            "-p",
            f"127.0.0.1:{self.port}:{sp['port']}",
            "-v",
            f"{self.data_dir}:{sp['mount']}",
        ]
        if self.cpus:
            args += ["--cpuset-cpus", str(self.cpus)]
        if self.mem_gb:
            args += ["--memory", tl.docker_memory(self.mem_gb)]
        if sp.get("host_user"):
            args += ["--user", f"{os.getuid()}:{os.getgid()}", "-v", "/etc/passwd:/etc/passwd:ro"]
        args += list(sp.get("extra", ()))
        for k, v in sp.get("env", {}).items():
            args += ["-e", f"{k}={v}"]
        return args + [sp["image"], *sp.get("args", ())]

    def start(self):
        """Create the container and start it (the first start of a life)."""
        os.makedirs(self.data_dir, exist_ok=True)
        if self.spec.get("world_writable"):
            os.chmod(
                self.data_dir, 0o777
            )  # an image that runs as its own user (not `host_user`) must be able to write the bind-mounted directory
        self.created = True  # recorded before the call, so that `remove` cleans up however `docker run` ends
        self.sh(*self.run_args())

    def running(self):
        r = self.sh("inspect", "-f", "{{.State.Running}}", self.name, check=False)
        return r.returncode == 0 and r.stdout.strip() == "true"

    def kill(self):
        """SIGKILL of this container, then wait until it has exited. Returns the seconds from the kill to the exit."""
        t = time.perf_counter()
        self.sh(*KILL_ARGS, self.name)
        deadline = time.monotonic() + EXIT_WAIT_S
        while self.running():
            if time.monotonic() > deadline:
                raise DockerError(f"container {self.name} still running {EXIT_WAIT_S} s after the kill")
            time.sleep(0.05)
        self.kills.append((self.name, time.perf_counter() - t))
        return self.kills[-1][1]

    def restart(self):
        """Start the same container again after a kill or a clean stop: same data directory, flags, cpuset, memory cap and port."""
        self.sh("start", self.name)

    def stop(self, grace_s=120):
        """A clean stop (the image's stop signal, then SIGKILL after `grace_s`). Returns the seconds it took."""
        t = time.perf_counter()
        self.sh("stop", "-t", str(grace_s), self.name)
        return time.perf_counter() - t

    def remove(self):
        if self.created:
            self.sh("rm", "-f", "-v", self.name, check=False)
            self.created = False

    def logs_tail(self, n=5):
        return self.sh("logs", "--tail", str(n), self.name, check=False).stderr[-300:]
