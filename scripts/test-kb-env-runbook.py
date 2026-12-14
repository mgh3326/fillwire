"""Exercise the documented KB env transfer with synthetic values only."""

import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
readme_path = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "README.md"
readme = readme_path.read_text()
block = next(
    block
    for block in re.findall(r"```sh\n(.*?)```", readme, re.S)
    if "# kb.env complete" in block and 'KB_APP_KEY "$KB_APP_KEY"' in block
)
subprocess.run(["bash", "-n"], input=block, text=True, check=True)

producer_line = next(line for line in block.splitlines() if "sh -c '" in line)
producer_args = shlex.split(producer_line.strip().removesuffix("\\").rstrip())
assert producer_args[:2] == ["sh", "-c"], producer_args
producer = producer_args[2]

consumer_line = next(line for line in block.splitlines() if line.lstrip().startswith("| ssh "))
consumer_args = shlex.split(consumer_line.strip().removeprefix("|").strip())
assert consumer_args[0] == "ssh" and len(consumer_args) == 3, consumer_args
consumer = consumer_args[2]

keys = ("KB_APP_KEY", "KB_APP_SECRET", "KB_CHART_IP_ADDR", "KB_CHART_MAC_ADDR")
first_printf = producer.index("printf")
for key in keys:
    guard = f"${{{key}:?"
    assert producer.index(guard) < first_printf, key
assert producer.rfind("# kb.env complete") > first_printf

values = {
    "KB_APP_KEY": "synthetic-key",
    "KB_APP_SECRET": "synthetic-secret",
    "KB_CHART_IP_ADDR": "192.0.2.10",
    "KB_CHART_MAC_ADDR": "02-00-00-00-00-10",
}


def transfer(home: Path, data: bytes) -> subprocess.CompletedProcess:
    env = {"HOME": str(home), "PATH": "/usr/bin:/bin"}
    return subprocess.run(
        ["sh", "-c", consumer],
        input=data,
        capture_output=True,
        env=env,
        timeout=5,
    )


for key in keys:
    for empty in (False, True):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            target_dir = home / "minute-backfill"
            target_dir.mkdir()
            destination = target_dir / "kb.env"
            previous = b"previous working config\n"
            destination.write_bytes(previous)

            producer_env = {"HOME": str(home), "PATH": "/usr/bin:/bin", **values}
            if empty:
                producer_env[key] = ""
            else:
                producer_env.pop(key)
            result = subprocess.run(
                ["sh", "-c", producer],
                capture_output=True,
                env=producer_env,
                timeout=5,
            )
            assert result.returncode != 0, key
            assert result.stdout == b"", key
            assert key.encode() in result.stderr, key

            # The SSH consumer still runs after a failed pipeline producer.
            remote = transfer(home, result.stdout)
            assert remote.returncode != 0, key
            assert destination.read_bytes() == previous, key
            assert not (target_dir / "kb.env.new").exists(), key
print("KB producer rejects each missing or empty value before writing")

with tempfile.TemporaryDirectory() as directory:
    home = Path(directory)
    target_dir = home / "minute-backfill"
    target_dir.mkdir()
    destination = target_dir / "kb.env"
    previous = b"previous working config\n"
    destination.write_bytes(previous)

    producer_env = {"HOME": str(home), "PATH": "/usr/bin:/bin", **values}
    result = subprocess.run(
        ["sh", "-c", producer],
        capture_output=True,
        env=producer_env,
        timeout=5,
        check=True,
    )
    remote = transfer(home, result.stdout)
    assert remote.returncode == 0
    saved = destination.read_text()
    expected_credentials = (("KB_APP_KEY", "synthetic-key"), ("KB_APP_SECRET", "synthetic-secret"))
    for name, value in expected_credentials:
        assert f"{name}={value}\n" in saved
    assert saved.splitlines()[-1] == "# kb.env complete"
    assert not (target_dir / "kb.env.new").exists()

    destination.write_bytes(previous)
    partial = "".join(f"{name}={value}\n" for name, value in expected_credentials).encode()
    remote = transfer(home, partial)
    assert remote.returncode != 0
    assert destination.read_bytes() == previous
    assert not (target_dir / "kb.env.new").exists()
print("KB consumer promotes only a complete marker-terminated transfer")
