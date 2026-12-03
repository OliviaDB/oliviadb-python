<!-- SPDX-License-Identifier: Apache-2.0 -->
# The native library in the wheels

The wheels of `oliviadb-dli` carry `liboliviadb_dli` in `oliviadb_dli/lib/`: OliviaDB's DL/I
library, taken from the GitHub Release of the OliviaDB core (https://github.com/OliviaDB/oliviadb)
of the same version and checked against its `SHA256SUMS`. It is licensed under AGPL-3.0-only or
OliviaDB's commercial licence (`LICENSE-native.md`, the core's `LICENSE.md`; its third-party
notices in `THIRD_PARTY-native.md`); its source is that repository at the release's tag.

The Python code is Apache-2.0 (`LICENSE`). A wheel as a whole:
`Apache-2.0 AND (AGPL-3.0-only OR LicenseRef-OliviaDB-Commercial)`.
