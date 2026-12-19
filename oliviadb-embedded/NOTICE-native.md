<!-- SPDX-License-Identifier: Apache-2.0 -->
# The native library in the wheels

The wheels of `oliviadb-embedded` carry `liboliviadb_embedded_ffi` in `oliviadb/_native/`: OliviaDB's
embedded aggregate engine, taken from the GitHub Release of the OliviaDB core
(https://github.com/OliviaDB/oliviadb) of the same version and checked against its `SHA256SUMS`. It is
licensed under Apache-2.0, like the Python code (`LICENSE`; the core's licence summary is
`LICENSE-native.md`, its third-party notices `THIRD_PARTY-native.md`); its source is that repository at
the release's tag. A wheel as a whole is `Apache-2.0`.
