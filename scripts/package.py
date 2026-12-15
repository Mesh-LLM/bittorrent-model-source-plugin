"""Package an already-built native executable using mesh-llm plugin conventions."""
import gzip
import hashlib
from pathlib import Path
import subprocess
import tarfile
import tomllib
import zipfile

root = Path(__file__).resolve().parents[1]
version = tomllib.loads((root / "Cargo.toml").read_text())["package"]["version"]
target = next(
    line.split(": ", 1)[1]
    for line in subprocess.check_output(["rustc", "-vV"], text=True).splitlines()
    if line.startswith("host: ")
)
windows = "windows" in target
binary = "bittorrent.exe" if windows else "bittorrent"
files = [(root / "target/release" / binary, binary)] + [
    (root / name, name) for name in ("plugin.toml", "README.md", "LICENSE")
]
for source, _ in files:
    if not source.is_file():
        raise SystemExit(f"Missing {source}; run `just build` first")
(root / "dist").mkdir(exist_ok=True)
archive = root / "dist" / f"bittorrent-v{version}-{target}.{'zip' if windows else 'tar.gz'}"


def normalize_tarinfo(info: tarfile.TarInfo) -> tarfile.TarInfo:
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    info.mtime = 0
    return info


if windows:
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as bundle:
        for source, name in files:
            zi = zipfile.ZipInfo(f"bittorrent/{name}", date_time=(1980, 1, 1, 0, 0, 0))
            bundle.writestr(zi, source.read_bytes(), compress_type=zipfile.ZIP_DEFLATED)
else:
    with archive.open("wb") as raw_out:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw_out, mtime=0) as gz_out:
            with tarfile.open(fileobj=gz_out, mode="w") as bundle:
                for source, name in files:
                    bundle.add(
                        source,
                        arcname=f"bittorrent/{name}",
                        filter=normalize_tarinfo,
                    )
archive.with_name(archive.name + ".sha256").write_text(
    f"{hashlib.sha256(archive.read_bytes()).hexdigest()}  {archive.name}\n"
)
print(archive)
