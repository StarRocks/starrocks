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

import com.starrocks.persist.image.coverage.ImageV3FieldCoverageTool.CheckResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "starrocks.imageCoverage.enabled", matches = "true")
public class ImageV3FieldCoverageTest {
    @Test
    public void checkProductionImage() throws Exception {
        String mode = System.getProperty(ImageV3FieldCoverageTool.MODE, "strict");
        CheckResult result = ImageV3FieldCoverageTool.check(mode, System.getProperty(ImageV3FieldCoverageTool.INPUT),
                System.getProperty(ImageV3FieldCoverageTool.RUN));
        String diagnostic = ImageV3FieldCoverageTool.format(result);
        System.out.print(diagnostic);
        String report = System.getProperty(ImageV3FieldCoverageTool.REPORT);
        if (report != null) {
            ImageV3FieldCoverageTool.write(result, Path.of(report));
        }
        if (mode.equals("strict")) {
            assertTrue(result.passed(), diagnostic);

        }
    }
}
