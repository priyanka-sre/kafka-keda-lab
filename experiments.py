"""Run a failure experiment on the cluster that setup.sh creates.

Usage: python3 experiments.py scaling|broker|consumer
"""
import json
import subprocess
import sys
import time

APPS_NODE = "lab-worker"


def run(*command, check=True):
    return subprocess.run(command, check=check, text=True, capture_output=True).stdout.strip()


def kubectl(*args, check=True):
    return run("kubectl", "--context", "kind-lab", "-n", "kafka", *args, check=check)


def start_job(name, *args):
    job = {
        "apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name},
        "spec": {"backoffLimit": 0, "template": {"spec": {
            "restartPolicy": "Never", "nodeSelector": {"lab": "apps"},
            "containers": [{"name": "lab", "image": "kafka-keda-lab:local",
                            "imagePullPolicy": "Never", "args": list(args)}]}}}}
    subprocess.run(["kubectl", "--context", "kind-lab", "-n", "kafka", "create", "-f", "-"],
                   input=json.dumps(job), text=True, check=True, capture_output=True)


def finish_job(name, timeout=420):
    """Wait for a job and return the JSON on its last line of output."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status = json.loads(kubectl("get", "job", name, "-o", "json")).get("status", {})
        if status.get("succeeded") or status.get("failed"):
            output = kubectl("logs", f"job/{name}")
            if status.get("failed"):
                raise SystemExit(f"{name} failed: {output[-600:]}")
            return json.loads(output.splitlines()[-1])
        time.sleep(1)
    raise SystemExit(f"{name} did not finish in {timeout}s")


def consumers():
    status = json.loads(kubectl("get", "deployment", "consumer", "-o", "json"))["status"]
    return status.get("readyReplicas", 0)


def wait_for_consumers(wanted, timeout=180):
    """Wait until wanted(count) is true. Return the seconds it took."""
    start = time.monotonic()
    while not wanted(consumers()):
        if time.monotonic() - start > timeout:
            raise SystemExit(f"still {consumers()} consumers after {timeout}s")
        time.sleep(1)
    return round(time.monotonic() - start)


def report(name, message):
    # "::notice" also shows the line on the GitHub Actions run page.
    print(f"::notice title={name}::{message}", flush=True)


def scaling(run_id):
    """A burst arrives while no consumer runs."""
    wait_for_consumers(lambda count: count == 0)
    start = time.monotonic()
    start_job(f"produce-{run_id}", "produce", run_id, "6000")
    wait_for_consumers(lambda count: count >= 1)
    report("scaling", f"0 to 1 consumer after {round(time.monotonic() - start)}s")
    wait_for_consumers(lambda count: count == 6)
    report("scaling", f"6 consumers after {round(time.monotonic() - start)}s")
    finish_job(f"produce-{run_id}")
    start_job(f"verify-{run_id}", "verify", run_id, "6000")
    result = finish_job(f"verify-{run_id}")
    report("scaling", f"6000 messages done after {round(time.monotonic() - start)}s: {result}")
    report("scaling", f"back to 0 consumers {wait_for_consumers(lambda count: count == 0)}s later")


def broker(run_id):
    """The node under one broker is killed while messages are being sent."""
    node = kubectl("get", "pod", "lab-node-0", "-o", "jsonpath={.spec.nodeName}")
    start_job(f"produce-{run_id}", "produce", run_id, "6000", "--rate", "100")
    time.sleep(20)
    run("docker", "kill", node)
    try:
        sent = finish_job(f"produce-{run_id}")
        report("broker", f"{node} killed while sending: {sent}")
        start_job(f"verify-{run_id}", "verify", run_id, "6000")
        report("broker", f"checked with the broker still down: {finish_job(f'verify-{run_id}')}")
    finally:
        run("docker", "start", node)
    start_job(f"sync-{run_id}", "in-sync")
    report("broker", f"node started again, all replicas in sync: {finish_job(f'sync-{run_id}')}")


def consumer(run_id):
    """Every consumer is killed with SIGKILL in the middle of its work."""
    start_job(f"produce-{run_id}", "produce", run_id, "6000")
    wait_for_consumers(lambda count: count == 6)
    time.sleep(5)
    killed = run("docker", "exec", APPS_NODE, "sh", "-c",
                 "crictl ps -q --name '^consumer$' | xargs crictl stop --timeout 0").split()
    if not killed:
        raise SystemExit("no consumer was killed")
    finish_job(f"produce-{run_id}")
    start_job(f"verify-{run_id}", "verify", run_id, "6000")
    report("consumer", f"{len(killed)} consumers killed: {finish_job(f'verify-{run_id}')}")


EXPERIMENTS = {"scaling": scaling, "broker": broker, "consumer": consumer}

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in EXPERIMENTS:
        raise SystemExit(__doc__)
    EXPERIMENTS[sys.argv[1]](f"{sys.argv[1]}-{int(time.time())}")
