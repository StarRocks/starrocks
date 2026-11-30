// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.persist.image.coverage;

import com.google.gson.GsonBuilder;
import com.starrocks.persist.image.coverage.CoverageVerifier.Code;
import com.starrocks.persist.image.coverage.CoverageVerifier.Issue;
import com.starrocks.persist.image.coverage.CoverageVerifier.Report;
import com.starrocks.persist.image.coverage.CoverageVerifier.Scope;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

final class ImageV3FieldCoverageTool {
    static final String MODE = "starrocks.imageCoverage.mode";
    static final String REPORT = "starrocks.imageCoverage.report";
    static final String RUN = "starrocks.imageCoverage.run";
    static final String INPUT = "starrocks.imageCoverage.input";

    record CheckResult(int schemaVersion, String mode, String status, String sourceDigest, String runId,
                       String javaVersion, String profile, List<String> scope, int v2Entries, boolean dispatchComplete,
                       boolean runtimeRegistry, boolean fullImage, List<Issue> dispatchIssues, List<Report> managers,
                       Map<String, String> classDigests) {
        boolean passed() {
            return status.equals("pass");
        }
    }

    static CheckResult check(String mode, String sourceDigest, String runId) {
        if (!mode.equals("strict") && !mode.equals("report-only")) {
            throw new IllegalArgumentException("Unknown image coverage mode " + mode);
        }
        ClassFiles classes = new ClassFiles();
        ImageBytecode bytecode = new ImageBytecode(classes);
        ImageTypes types = new ImageTypes(classes, bytecode);
        ImageDispatch.Discovery discovery = new ImageDispatch(classes, types).discover();
        CoverageVerifier verifier = new CoverageVerifier(classes, bytecode, types);
        List<Report> reports = discovery.scopes().stream().map(verifier::check).toList();
        boolean dispatchComplete = !reports.isEmpty() && discovery.issues().stream().noneMatch(issue ->
                issue.code() == Code.UNKNOWN_IMAGE_DISPATCH || issue.code() == Code.UNKNOWN_IMAGE_ROOT_TYPE
                        || issue.code() == Code.MISSING_CODEC);
        boolean complete = dispatchComplete && discovery.issues().isEmpty() && reports.stream().allMatch(Report::passed);
        String status = mode.equals("report-only") ? "report" : complete ? "pass" : "fail";
        return new CheckResult(3, mode, status, sourceDigest, runId, Runtime.version().toString(), "community",
                discovery.scopes().stream().map(Scope::name).distinct().toList(), discovery.v2Entries(), dispatchComplete,
                discovery.runtimeRegistry(), complete && discovery.runtimeRegistry(), discovery.issues(),
                reports, new TreeMap<>(classes.digests()));
    }

    static String format(CheckResult result) {
        long passed = result.managers().stream().filter(Report::passed).count();
        StringBuilder text = new StringBuilder("Image V3 field coverage (")
                .append(result.mode()).append(") ").append(result.status()).append('\n')
                .append("V2 save entry points=").append(result.v2Entries())
                .append("  dispatchComplete=").append(result.dispatchComplete())
                .append("  analyzed implementations=").append(result.managers().size())
                .append("  field checks passed=").append(passed)
                .append("  runtimeRegistry=").append(result.runtimeRegistry())
                .append("  fullImage=").append(result.fullImage()).append('\n');
        for (Issue issue : result.dispatchIssues()) {
            text.append(issue.scope()).append('\n');
            appendIssue(text, issue);
        }
        for (Report manager : result.managers()) {
            text.append(manager.scope()).append("  roots=").append(manager.v2PayloadTypes().size())
                    .append("  inventoryComplete=").append(manager.inventoryComplete())
                    .append("  fields=")
                    .append(manager.covered().size()).append('/').append(manager.obligations())
                    .append("  issues=").append(manager.issues().size()).append('\n');
            for (Issue issue : manager.issues()) {
                appendIssue(text, issue);
            }
        }
        return text.toString();
    }

    private static void appendIssue(StringBuilder text, Issue issue) {
        text.append("  ").append(issue.code());
        if (issue.field() != null) {
            text.append(' ').append(issue.field());
        } else if (issue.concreteType() != null) {
            text.append(' ').append(issue.concreteType());
        }
        text.append("  ").append(issue.detail()).append('\n');
    }

    static void write(CheckResult result, Path report) throws IOException {
        Path absolute = report.toAbsolutePath();
        Files.createDirectories(absolute.getParent());
        Files.writeString(absolute, new GsonBuilder().setPrettyPrinting().create().toJson(result) + '\n');
    }

    private ImageV3FieldCoverageTool() {
    }
}
