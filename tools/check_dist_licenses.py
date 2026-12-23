# SPDX-License-Identifier: Apache-2.0
"""Every wheel and sdist given carries LICENSE and NOTICE (Apache-2.0, section 4(a) and 4(d))."""

import sys
import tarfile
import zipfile

bad = []
for path in sys.argv[1:]:
    if path.endswith(".whl"):
        with zipfile.ZipFile(path) as z:
            names = [n.split(".dist-info/licenses/")[1] for n in z.namelist() if ".dist-info/licenses/" in n]
    else:
        with tarfile.open(path) as t:
            # NAME-VERSION/FILE: the files at the top of the sdist.
            names = [n.split("/", 1)[1] for n in t.getnames() if n.count("/") == 1]
    missing = [f for f in ("LICENSE", "NOTICE") if f not in names]
    if missing:
        bad.append(f"{path}: no {', '.join(missing)}")
if len(sys.argv) < 2:
    bad.append("no distribution was given")
if bad:
    sys.exit("\n".join(bad))
print(f"licence and NOTICE: {len(sys.argv) - 1} distributions")
