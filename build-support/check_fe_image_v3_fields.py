# Copyright 2021-present StarRocks, Inc. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Build the FE and check Image V3 coverage on that build's bytecode."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid
import xml.etree.ElementTree as ET

REPO = Path(__file__).resolve().parent.parent
TARGET = REPO / "fe" / "fe-core" / "target"
SUITES = (
    "com.starrocks.persist.image.coverage.ImageV3FieldCoverageTest",
    "com.starrocks.persist.image.coverage.BytecodeFieldCoverageTest",
    "com.starrocks.persist.image.coverage.ImageDispatchTest",
)


def files_under(root, excluded):
    for directory, dirs, files in os.walk(root):
        dirs[:] = sorted(name for name in dirs if name not in excluded)
        for name in sorted(files):
            path = Path(directory) / name
            if path.is_file():
                yield path


def digest_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.digest()


def digest_tree(paths, base):
    digest = hashlib.sha256()
    for path in sorted(paths):
        name = os.fsencode(path.relative_to(base))
        digest.update(len(name).to_bytes(8, "big"))
        digest.update(name)
        digest.update(digest_file(path))
    return digest.hexdigest()


def source_digest(output):
    paths = [REPO / name for name in ("env.sh", "build.sh", "run-fe-ut.sh")]
    excluded = {"target", "build", ".gradle", ".git", "__pycache__", "test-output"}
    for name in ("fe", "gensrc", "build-support", ".mvn"):
        paths.extend(path for path in files_under(REPO / name, excluded)
                     if path.suffix not in {".class", ".log", ".pyc"} and path != output)
    return digest_tree(paths, REPO)


def suites():
    results = {}
    classpath = None
    for name in SUITES:
        suite_file = TARGET / "surefire-reports" / f"TEST-{name}.xml"
        if not suite_file.is_file():
            raise ValueError(f"Required suite did not write a report: {name}")
        suite = ET.parse(suite_file).getroot()
        counts = {key: int(suite.get(key, "0")) for key in ("tests", "failures", "errors", "skipped")}
        if not counts["tests"] or counts["skipped"]:
            raise ValueError(f"Required suite was not fully exercised: {name} {counts}")
        results[name] = counts
        if name == SUITES[0]:
            classpath = next((prop.get("value") for prop in suite.findall("./properties/property")
                              if prop.get("name") == "surefire.test.class.path"), None)
    if not classpath:
        raise ValueError("Missing FE test classpath in the Surefire report")
    return results, classpath


def classpath_digest(classpath):
    digest = hashlib.sha256()
    for entry in classpath.split(os.pathsep):
        path = Path(entry)
        if path.is_dir():
            content = bytes.fromhex(digest_tree(files_under(path, set()), path))
        elif path.is_file():
            content = digest_file(path)
        else:
            raise ValueError(f"Missing classpath entry: {entry}")
        digest.update(os.fsencode(entry))
        digest.update(b"\0")
        digest.update(content)
    return digest.hexdigest()


def write_report(output, report):
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=output.parent, delete=False) as handle:
        try:
            json.dump(report, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.close()
            os.replace(handle.name, output)
        finally:
            Path(handle.name).unlink(missing_ok=True)


def run(mode, output, jobs):
    fingerprint = source_digest(output)
    run_id = uuid.uuid4().hex
    maven = os.environ.get("CUSTOM_MVN") or "mvn"
    with tempfile.TemporaryDirectory(prefix="fe-image-coverage-") as temp:
        java_report = Path(temp) / "coverage.json"
        command = [
            maven, "-B", "-T", str(jobs), "-pl", "fe-core", "-am", "-Pimage-v3-field-coverage",
            "clean", "test", "-Dmaven.clean.skip=false", "-Dmaven.test.skip=false", "-DskipTests=false",
            "-Djacoco.skip=true", "-DfailIfNoTests=false", "-Dsurefire.failIfNoSpecifiedTests=false",
            "-Dtest=" + ",".join(SUITES),
            "-Dstarrocks.imageCoverage.mode=" + mode,
            "-Dstarrocks.imageCoverage.input=" + fingerprint,
            "-Dstarrocks.imageCoverage.run=" + run_id,
            "-Dstarrocks.imageCoverage.report=" + str(java_report),
        ]
        env = os.environ.copy()
        env.setdefault("STARROCKS_HOME", str(REPO))
        env.setdefault("FE_UT_PARALLEL", "2")
        env["ASYNC_PROFILER_ENABLED"] = "false"
        build = subprocess.run(command, cwd=REPO / "fe", env=env, check=False)
        if source_digest(output) != fingerprint:
            print("STALE_BUILD_INPUT  FE inputs changed during the build or check", file=sys.stderr)
            return 2
        if not java_report.is_file():
            print("Image V3 field coverage produced no fresh report", file=sys.stderr)
            return 2
        report = json.loads(java_report.read_text(encoding="utf-8"))
        if (report.get("sourceDigest"), report.get("runId"), report.get("mode")) != (fingerprint, run_id, mode):
            raise ValueError("STALE_BUILD_INPUT  Report does not belong to this build")
        counts, classpath = suites()
        report["requiredSuites"] = counts
        report["classpathDigest"] = classpath_digest(classpath)
        failed_tests = any(result["failures"] or result["errors"] for result in counts.values())
        passed = not failed_tests and build.returncode == 0 and (
            report.get("status") == ("pass" if mode == "strict" else "report"))
        report["complete"] = True
        if mode == "strict":
            report["status"] = "pass" if passed else "fail"
        if output is not None:
            write_report(output, report)
        if build.returncode and not failed_tests:
            return 2
        return 0 if passed else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--strict", action="store_const", const="strict", dest="mode")
    mode.add_argument("--report-only", action="store_const", const="report-only", dest="mode")
    parser.set_defaults(mode="strict")
    parser.add_argument("--report-json", type=Path, help="Write the report and build fingerprints to this path")
    parser.add_argument("--jobs", type=int, default=16, help="Parallel Maven reactor threads")
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    output = args.report_json.resolve() if args.report_json is not None else None
    try:
        return run(args.mode, output, args.jobs)
    except (OSError, ValueError, KeyError, ET.ParseError) as error:
        print(f"Image V3 field coverage infrastructure failure: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
