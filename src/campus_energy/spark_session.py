"""One local Spark session with Delta, pinned to UTC."""

from __future__ import annotations

import os
import subprocess
import sys
import urllib.request
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from campus_energy.config import ROOT

_WINUTILS = (
    "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/winutils.exe",
    "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/hadoop.dll",
)

def _java_major(home: Path) -> int:
    java = home / "bin" / "java.exe"
    if not java.exists():
        java = home / "bin" / "java"
    if not java.exists():
        return 0
    proc = subprocess.run(
        [str(java), "-version"],
        capture_output=True,
        text=True,
        check=False,
    )
    text = (proc.stderr or "") + (proc.stdout or "")
    for token in text.split():
        if token.startswith('"') and "." in token:
            try:
                return int(token.strip('"').split(".")[0])
            except ValueError:
                return 0
    return 0


def _candidate_jdks() -> list[Path]:
    roots = [
        Path(r"C:\Program Files\Microsoft"),
        Path(r"C:\Program Files\Eclipse Adoptium"),
        Path(r"C:\Program Files\Java"),
        Path(r"C:\Program Files\Amazon Corretto"),
    ]
    found: list[Path] = []
    for root in roots:
        if not root.exists():
            continue
        found.extend(p for p in root.glob("jdk-17*") if p.is_dir())
        found.extend(p for p in root.glob("jdk-21*") if p.is_dir())
    return found


def prepare_hadoop() -> None:
    """Spark unpacks the Delta jar with a chmod, and Windows has no winutils unless we add one."""
    if sys.platform != "win32":
        return
    if os.environ.get("HADOOP_HOME"):
        return
    home = ROOT / ".hadoop"
    binary = home / "bin"
    binary.mkdir(parents=True, exist_ok=True)
    for url in _WINUTILS:
        target = binary / url.rsplit("/", 1)[-1]
        if target.exists() and target.stat().st_size > 0:
            continue
        urllib.request.urlretrieve(url, target)
    os.environ["HADOOP_HOME"] = str(home)
    os.environ["PATH"] = str(binary) + os.pathsep + os.environ.get("PATH", "")


def prepare_java() -> None:
    """Spark 3.5 needs JDK 17+. The machine JAVA_HOME may still point at JDK 8."""
    home = os.environ.get("JAVA_HOME", "")
    if home:
        path = Path(home)
        if path.name.lower() == "bin":
            path = path.parent
        if _java_major(path) >= 17:
            os.environ["JAVA_HOME"] = str(path)
            os.environ["PATH"] = str(path / "bin") + os.pathsep + os.environ.get("PATH", "")
            return
    for folder in _candidate_jdks():
        if _java_major(folder) >= 17:
            os.environ["JAVA_HOME"] = str(folder)
            os.environ["PATH"] = str(folder / "bin") + os.pathsep + os.environ.get("PATH", "")
            return
    raise RuntimeError(
        "PySpark needs JDK 17. Install it and set JAVA_HOME to the JDK folder, not its bin directory."
    )


def get_spark(app_name: str = "campus-energy-pulse") -> SparkSession:
    prepare_java()
    prepare_hadoop()
    # On this machine localhost is IPv6 and the Python worker dials 127.0.0.1.
    # The worker then dies before it can answer, which looks like a random crash.
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    # An Arabic Windows locale makes Java format commit ids as ٠٠٠....json.
    # Delta then looks for 000....json and says the table does not exist.
    os.environ["JAVA_TOOL_OPTIONS"] = (
        "-Djava.net.preferIPv4Stack=true -Duser.language=en -Duser.country=US"
    )
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    existing = SparkSession.getActiveSession()
    if existing is not None:
        return existing

    warehouse = Path.cwd() / "output" / "spark-warehouse"
    warehouse.mkdir(parents=True, exist_ok=True)
    derby = Path.cwd() / "output" / "derby"
    derby.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[1]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem")
        .config("spark.sql.warehouse.dir", warehouse.as_posix())
        .config(
            "spark.driver.extraJavaOptions",
            f"-Dderby.system.home={derby.as_posix()} -Duser.language=en -Duser.country=US",
        )
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()
