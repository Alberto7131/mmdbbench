"""SQLite's own vector extension `vec1`, built as a loadable extension from the pinned SQLite source release (humemai/mmdbbench#635).

`vec1` has no package: it is `ext/vec1/vec1.c` of the SQLite source release. It must come from the same release as the SQLite library that loads it, and the
`sqlite3` of the Python in the client image is older (3.46.1). So the arm runs in `apsw`, which bundles SQLite, with `apsw` pinned to the release of the
source below (`APSW_VERSION`), and the extension is compiled here from the pinned archive. Nothing is fetched without a SHA-256 to check it against, the
two archives below and the file inside. The pins are the ones of humemai/humemdb (`crates/humemdb/vec1/PIN`: the same release, `src_sha256` and `vec1_sha256`).
"""

import hashlib
import io
import os
import platform
import subprocess  # nosec B404
import tempfile
import urllib.request
import zipfile

RELEASE = "3540100"  # the release's file name: SQLite 3.54.1
SQLITE_VERSION = "3.54.1"
APSW_VERSION = "3.54.1.0"  # apsw bundles the SQLite library of this release
SRC_URL = f"https://sqlite.org/2026/sqlite-src-{RELEASE}.zip"
SRC_SHA256 = "387e7f6cad4797b17848c07d453dc6606917bb356a6cfe5a3abafd38c240c71b"
VEC1_SHA256 = (
    "a38c62274093bec34631831371ad433703d6dde7fa9ecd6088da4ed33d4a61f9"  # ext/vec1/vec1.c inside the source archive
)
AMALGAMATION_URL = f"https://sqlite.org/2026/sqlite-amalgamation-{RELEASE}.zip"  # sqlite3.h and sqlite3ext.h, the headers a loadable extension compiles against
AMALGAMATION_SHA256 = "0a9c8e34352dad46006aa82836d5383bff9dc6bc9ce5a60553c05aa30e6ad1f9"
VEC1_VERSION = "0.8"  # what `vec1_info()` of this file reports
# The compile line of the vec1 manual ("compile with SIMD support and aggressive compiler optimizations"): -O3 and NDEBUG, plus AVX2 and FMA on x86-64 (NEON on ARM needs no switch).
FLAGS_X86 = ("-O3", "-DNDEBUG", "-mavx2", "-mfma")
FLAGS_OTHER = ("-O3", "-DNDEBUG")


def flags():
    return FLAGS_X86 if platform.machine().lower() in ("x86_64", "amd64") else FLAGS_OTHER


def _fetch(url, sha256):
    with urllib.request.urlopen(url, timeout=120) as r:  # nosec B310  a fixed https URL, checked against its SHA-256 below
        data = r.read()
    got = hashlib.sha256(data).hexdigest()
    if got != sha256:
        raise RuntimeError(f"{url} has SHA-256 {got}, the pin says {sha256}")
    return data


def _member(zip_bytes, name):
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as z:
        return z.read(name)


def library_path(cache_dir):
    return os.path.join(cache_dir, f"vec1-{RELEASE}", "vec1.so")


def ensure(cache_dir):
    """The path of the compiled `vec1.so`, built once under `cache_dir` from the pinned archives (atomic: cells that start together build into their own temporary folder)."""
    so = library_path(cache_dir)
    if os.path.exists(so):
        return so
    os.makedirs(os.path.dirname(so), exist_ok=True)
    with tempfile.TemporaryDirectory(dir=os.path.dirname(so)) as tmp:
        src = _fetch(SRC_URL, SRC_SHA256)
        c = _member(src, f"sqlite-src-{RELEASE}/ext/vec1/vec1.c")
        if hashlib.sha256(c).hexdigest() != VEC1_SHA256:
            raise RuntimeError(f"ext/vec1/vec1.c of {SRC_URL} does not have the pinned SHA-256 {VEC1_SHA256}")
        amal = _fetch(AMALGAMATION_URL, AMALGAMATION_SHA256)
        for h in ("sqlite3.h", "sqlite3ext.h"):
            with open(os.path.join(tmp, h), "wb") as f:
                f.write(_member(amal, f"sqlite-amalgamation-{RELEASE}/{h}"))
        with open(os.path.join(tmp, "vec1.c"), "wb") as f:
            f.write(c)
        out = os.path.join(tmp, "vec1.so")
        subprocess.run(  # nosec B603
            [
                os.environ.get("CC", "cc"),
                *flags(),
                "-I",
                tmp,
                os.path.join(tmp, "vec1.c"),
                "-shared",
                "-fPIC",
                "-o",
                out,
            ],
            check=True,
        )
        os.replace(out, so)
    return so
