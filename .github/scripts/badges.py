# SPDX-License-Identifier: LicenseRef-MITNC-1.0

"""Round the original Shields badges without changing their text or colors."""

import os
import subprocess
from pathlib import Path
from xml.etree import ElementTree

SOURCES = {
    "ci": "github/actions/workflow/status/zydo/rotapool/ci.yml?branch=main&label=CI&logo=githubactions&logoColor=white",
    "pypi": "pypi/v/rotapool?label=PyPI&logo=pypi&logoColor=white&color=2563eb",
    "license": "badge/License-MITNC--1.0-6e7781.svg?label=License",
}
CLIP = (
    '<clipPath id="corners"><rect width="100%" height="100%" rx="6"/></clipPath>'
    '<g clip-path="url(#corners)">'
)

output = Path(".github/badges")
output.mkdir(exist_ok=True)
for name, source in SOURCES.items():
    url = f"https://img.shields.io/{source}&style=for-the-badge&labelColor=1f2328"
    if run := os.getenv("GITHUB_RUN_ID"):
        url += f"&run={run}"
    svg = subprocess.check_output(
        ["curl", "-fsSL", "--retry", "3", "--max-time", "30", url], text=True
    )
    root = ElementTree.fromstring(svg)
    label = root.attrib["aria-label"]
    if root.get("height") != "28" or "</title>" not in svg or "#1f2328" not in svg:
        raise ValueError(f"Unexpected badge: {label}")
    print(label)
    rounded = svg.replace("</title>", "</title>" + CLIP, 1).replace("</svg>", "</g></svg>")
    ElementTree.fromstring(rounded)
    (output / f"{name}.svg").write_text(rounded)
