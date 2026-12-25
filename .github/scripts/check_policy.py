# SPDX-License-Identifier: LicenseRef-MITNC-1.0

"""Check the project's license declarations and training-only crawler policy."""

import hashlib
import subprocess
import tomllib
from pathlib import Path

LICENSE_ID = "LicenseRef-MITNC-1.0"
SPDX = f"SPDX-License-Identifier: {LICENSE_ID}"

# Pin the complete reviewed text, including attribution. Normalize checkout
# line endings so Windows and Unix checkouts agree.
LICENSE_SHA256 = "66eb50c6d1dd8f24f48cdc0e97b138290258749adacb4bd02e930659fbd03690"
license_text = Path("LICENSE").read_text(encoding="utf-8")
if hashlib.sha256(license_text.encode()).hexdigest() != LICENSE_SHA256:
    raise SystemExit(
        "LICENSE differs from the reviewed MITNC-1.0 text or copyright notice"
    )

project = tomllib.loads(Path("pyproject.toml").read_text())["project"]
if project.get("license") != LICENSE_ID or "LICENSE" not in project.get(
    "license-files", []
):
    raise SystemExit("Declare MITNC-1.0 and include LICENSE in pyproject.toml")

tracked = subprocess.check_output(["git", "ls-files", "-z", "*.py"], text=True)
for filename in tracked.split("\0"):
    if filename and f"# {SPDX}" not in Path(filename).read_text().splitlines()[:3]:
        raise SystemExit(f"{filename} needs an SPDX header for {LICENSE_ID}")

# Check every directive so an extra Allow or a broader crawler block cannot slip in.
rules = [
    line.partition("#")[0].strip()
    for line in Path("robots.txt").read_text().splitlines()
]
if list(filter(None, rules)) != ["User-agent: ClaudeBot", "Disallow: /"]:
    raise SystemExit("robots.txt must disallow only ClaudeBot on all paths")
