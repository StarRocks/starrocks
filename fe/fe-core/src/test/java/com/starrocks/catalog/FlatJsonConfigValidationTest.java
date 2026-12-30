// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.catalog;

import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.persist.gson.GsonUtils;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.thrift.TFlatJsonConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

/**
 * Unit test for flat JSON configuration validation logic.
 * This test focuses on the validation methods that were fixed in the bug fix.
 */
public class FlatJsonConfigValidationTest {

    @Test
    public void testTablePropertyBuildFlatJsonConfig() {
        // Test that TableProperty.buildFlatJsonConfig() works correctly with the fix
        
        // Test 1: Only flat_json.enable = false (should work)
        Map<String, String> properties1 = new HashMap<>();
        properties1.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "false");
        
        TableProperty tableProperty1 = new TableProperty(properties1);
        tableProperty1.buildFlatJsonConfig();
        
        FlatJsonConfig config1 = tableProperty1.getFlatJsonConfig();
        Assertions.assertNotNull(config1);
        Assertions.assertFalse(config1.getFlatJsonEnable());
        // Should use default values for other properties
        Assertions.assertEquals(Config.flat_json_null_factor, config1.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_sparsity_factory, config1.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_column_max, config1.getFlatJsonColumnMax());

        // Test 2: flat_json.enable = false with other properties (should not throw exception in gsonPostProcess)
        // This simulates the scenario where properties contain residual flat JSON properties
        // after setting flat_json.enable = false. The validation should be done at ALTER TABLE time,
        // not during deserialization/copy (gsonPostProcess).
        Map<String, String> properties2 = new HashMap<>();
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "false");
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, "0.1");
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR, "0.8");
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX, "50");
        
        TableProperty tableProperty2 = new TableProperty(properties2);
        // Should not throw exception - buildFlatJsonConfig should be tolerant in gsonPostProcess
        tableProperty2.buildFlatJsonConfig();
        
        FlatJsonConfig config2 = tableProperty2.getFlatJsonConfig();
        Assertions.assertNotNull(config2);
        Assertions.assertFalse(config2.getFlatJsonEnable());
        // The factors the user configured are kept even while disabled, so re-enabling restores them
        // instead of silently falling back to the Config defaults.
        Assertions.assertEquals(0.1, config2.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, config2.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, config2.getFlatJsonColumnMax());

        // Test 3: flat_json.enable = true with other properties (should work)
        Map<String, String> properties3 = new HashMap<>();
        properties3.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        properties3.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, "0.1");
        properties3.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR, "0.8");
        properties3.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX, "50");
        
        TableProperty tableProperty3 = new TableProperty(properties3);
        tableProperty3.buildFlatJsonConfig();
        
        FlatJsonConfig config3 = tableProperty3.getFlatJsonConfig();
        Assertions.assertNotNull(config3);
        Assertions.assertTrue(config3.getFlatJsonEnable());
        Assertions.assertEquals(0.1, config3.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, config3.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, config3.getFlatJsonColumnMax());

        // Test 4: flat_json.enable = true without other properties (should work with defaults)
        Map<String, String> properties4 = new HashMap<>();
        properties4.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        
        TableProperty tableProperty4 = new TableProperty(properties4);
        tableProperty4.buildFlatJsonConfig();
        
        FlatJsonConfig config4 = tableProperty4.getFlatJsonConfig();
        Assertions.assertNotNull(config4);
        Assertions.assertTrue(config4.getFlatJsonEnable());
        Assertions.assertEquals(Config.flat_json_null_factor, config4.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_sparsity_factory, config4.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_column_max, config4.getFlatJsonColumnMax());
    }

    @Test
    public void testBuildFlatJsonConfigPreservesPropertiesAcrossReload() {
        // Regression test for the durability bug: buildFlatJsonConfig() runs on every FE image load
        // (gsonPostProcess). The previous implementation read the factors via
        // analyzerDoubleProp/analyzeIntProp, which call properties.remove(), so each reload stripped the
        // factor keys from the serialized properties map. The config looked correct on the first load,
        // but after the next checkpoint only flat_json.enable survived and the factors reverted to
        // defaults. The fix reads the factors non-destructively (get()), so the keys must remain in the
        // map and the values must survive repeated buildFlatJsonConfig() calls.
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, "0.13");
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR, "0.71");
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX, "29");
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_VERSION, "7");

        TableProperty tableProperty = new TableProperty(properties);

        // First load (e.g. the image that recorded the ALTER).
        tableProperty.buildFlatJsonConfig();

        // The factor keys MUST still be present in the underlying map; this is exactly what the
        // remove-on-read implementation broke and what is lost on the next checkpoint.
        Map<String, String> afterFirstLoad = tableProperty.getProperties();
        Assertions.assertEquals("0.13", afterFirstLoad.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));
        Assertions.assertEquals("0.71", afterFirstLoad.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR));
        Assertions.assertEquals("29", afterFirstLoad.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX));
        Assertions.assertEquals("7", afterFirstLoad.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_VERSION));

        // Second load simulates the next FE restart reloading the checkpointed image. The factors must
        // still resolve to the configured values, not the Config defaults.
        tableProperty.buildFlatJsonConfig();
        FlatJsonConfig config = tableProperty.getFlatJsonConfig();
        Assertions.assertNotNull(config);
        Assertions.assertTrue(config.getFlatJsonEnable());
        Assertions.assertEquals(0.13, config.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.71, config.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(29, config.getFlatJsonColumnMax());
        Assertions.assertEquals(7, config.getVersion());

        // toProperties() (what gets written into the next image) must still carry the factors.
        Map<String, String> serialized = config.toProperties();
        Assertions.assertEquals("0.13", serialized.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));
        Assertions.assertEquals("0.71", serialized.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR));
        Assertions.assertEquals("29", serialized.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX));
    }

    @Test
    public void testBuildFlatJsonConfigToleratesMalformedValueOnImageLoad() {
        // buildFlatJsonConfig() runs in gsonPostProcess on every image load. A malformed value must not
        // throw (which would fail image load / FE startup); it should warn and fall back to defaults,
        // matching buildLakeCompactionMaxParallel().
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR, "not-a-number");

        TableProperty tableProperty = new TableProperty(properties);
        tableProperty.buildFlatJsonConfig();

        FlatJsonConfig config = tableProperty.getFlatJsonConfig();
        Assertions.assertNotNull(config);
        Assertions.assertTrue(config.getFlatJsonEnable());
        Assertions.assertEquals(Config.flat_json_null_factor, config.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_sparsity_factory, config.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_column_max, config.getFlatJsonColumnMax());
    }

    @Test
    public void testBuildFlatJsonConfigToleratesNullValueOnImageLoad() {
        // A null value under a flat_json factor key is a different failure mode from a malformed one:
        // Double.parseDouble(null) throws NullPointerException, not NumberFormatException. The map is
        // gson-deserialized from the image, and gson maps a JSON null to a null map value, so a
        // containsKey() guard does not imply the value is non-null. buildFlatJsonConfig() runs in
        // gsonPostProcess, so an escaping NPE fails the image load and the FE never comes up.
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "false");
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, null);

        TableProperty tableProperty = new TableProperty(properties);
        Assertions.assertDoesNotThrow(tableProperty::buildFlatJsonConfig);

        FlatJsonConfig config = tableProperty.getFlatJsonConfig();
        Assertions.assertNotNull(config);
        Assertions.assertFalse(config.getFlatJsonEnable());
        Assertions.assertEquals(Config.flat_json_null_factor, config.getFlatJsonNullFactor(), 0.001);
    }

    @Test
    public void testBuildFlatJsonConfigToleratesNullValueForEveryFactor() {
        // Same for every key the builder parses, whatever flat_json.enable says.
        for (String key : new String[] {
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR,
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR,
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX,
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_VERSION}) {
            for (String enabled : new String[] {"true", "false"}) {
                Map<String, String> properties = new HashMap<>();
                properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, enabled);
                properties.put(key, null);

                TableProperty tableProperty = new TableProperty(properties);
                Assertions.assertDoesNotThrow(tableProperty::buildFlatJsonConfig,
                        "null value under " + key + " with flat_json.enable=" + enabled);

                FlatJsonConfig config = tableProperty.getFlatJsonConfig();
                Assertions.assertNotNull(config);
                Assertions.assertEquals(Config.flat_json_null_factor, config.getFlatJsonNullFactor(), 0.001);
                Assertions.assertEquals(Config.flat_json_sparsity_factory, config.getFlatJsonSparsityFactor(), 0.001);
                Assertions.assertEquals(Config.flat_json_column_max, config.getFlatJsonColumnMax());
            }
        }
    }

    @Test
    public void testBuildFlatJsonConfigToleratesMalformedValueForEveryFactor() {
        // The malformed-string case must stay tolerated too, for both values of flat_json.enable:
        // #62617 made the builder read the factors unconditionally, so a disabled table now reaches
        // the same parses an enabled one always did.
        for (String key : new String[] {
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR,
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR,
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX,
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_VERSION}) {
            for (String enabled : new String[] {"true", "false"}) {
                Map<String, String> properties = new HashMap<>();
                properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, enabled);
                properties.put(key, "abc");

                TableProperty tableProperty = new TableProperty(properties);
                Assertions.assertDoesNotThrow(tableProperty::buildFlatJsonConfig,
                        "malformed value under " + key + " with flat_json.enable=" + enabled);

                FlatJsonConfig config = tableProperty.getFlatJsonConfig();
                Assertions.assertNotNull(config);
                Assertions.assertEquals(Config.flat_json_null_factor, config.getFlatJsonNullFactor(), 0.001);
                Assertions.assertEquals(Config.flat_json_sparsity_factory, config.getFlatJsonSparsityFactor(), 0.001);
                Assertions.assertEquals(Config.flat_json_column_max, config.getFlatJsonColumnMax());
            }
        }
    }

    @Test
    public void testGsonMapsJsonNullToANullPropertyValue() {
        // Evidence for the guard above: this is the deserializer the FE image uses, and it is what
        // turns a JSON null into a null map value. fromJson() also runs gsonPostProcess(), so this is
        // an image load in miniature -- it must not throw.
        String json = "{\"properties\":{\"flat_json.enable\":\"false\",\"flat_json.null.factor\":null,"
                + "\"flat_json.sparsity.factor\":null}}";

        TableProperty tableProperty =
                Assertions.assertDoesNotThrow(() -> GsonUtils.GSON.fromJson(json, TableProperty.class));

        Assertions.assertTrue(tableProperty.getProperties()
                .containsKey(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));
        Assertions.assertNull(tableProperty.getProperties()
                .get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));

        FlatJsonConfig config = tableProperty.getFlatJsonConfig();
        Assertions.assertNotNull(config);
        Assertions.assertFalse(config.getFlatJsonEnable());
        Assertions.assertEquals(Config.flat_json_null_factor, config.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_sparsity_factory, config.getFlatJsonSparsityFactor(), 0.001);

        // The serializer, by contrast, drops a null value instead of writing a JSON null (the image
        // builder does not set serializeNulls). So the FE cannot write such an image itself -- the
        // guard is there for an image or a replayed log that came from somewhere else.
        Map<String, String> withNull = new HashMap<>();
        withNull.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "false");
        withNull.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, null);
        String written = GsonUtils.GSON.toJson(new TableProperty(withNull));
        Assertions.assertFalse(written.contains(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR), written);
    }

    @Test
    public void testPropertyAnalyzerMethods() throws AnalysisException {
        // Test PropertyAnalyzer methods that were affected by the fix
        
        // Test 1: analyzeFlatJsonEnabled with false
        Map<String, String> properties1 = new HashMap<>();
        properties1.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "false");
        boolean result1 = PropertyAnalyzer.analyzeFlatJsonEnabled(properties1);
        Assertions.assertFalse(result1);

        // Test 2: analyzeFlatJsonEnabled with true
        Map<String, String> properties2 = new HashMap<>();
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        boolean result2 = PropertyAnalyzer.analyzeFlatJsonEnabled(properties2);
        Assertions.assertTrue(result2);

        // Test 3: analyzeFlatJsonEnabled with missing property (should return false)
        Map<String, String> properties3 = new HashMap<>();
        boolean result3 = PropertyAnalyzer.analyzeFlatJsonEnabled(properties3);
        Assertions.assertFalse(result3);

        // Test 4: analyzerDoubleProp with default value
        Map<String, String> properties4 = new HashMap<>();
        properties4.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        double nullFactor = PropertyAnalyzer.analyzerDoubleProp(properties4,
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, Config.flat_json_null_factor);
        Assertions.assertEquals(Config.flat_json_null_factor, nullFactor, 0.001);

        // Test 5: analyzeIntProp with default value
        int columnMax = PropertyAnalyzer.analyzeIntProp(properties4,
                PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX, Config.flat_json_column_max);
        Assertions.assertEquals(Config.flat_json_column_max, columnMax);
    }

    @Test
    public void testFlatJsonConfigConstructor() {
        // Test FlatJsonConfig constructor and methods
        
        // Test 1: Constructor with all parameters
        FlatJsonConfig config1 = new FlatJsonConfig(true, 0.1, 0.8, 50);
        Assertions.assertTrue(config1.getFlatJsonEnable());
        Assertions.assertEquals(0.1, config1.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, config1.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, config1.getFlatJsonColumnMax());

        // Test 2: Constructor with false enable
        FlatJsonConfig config2 = new FlatJsonConfig(false, 0.2, 0.9, 100);
        Assertions.assertFalse(config2.getFlatJsonEnable());
        Assertions.assertEquals(0.2, config2.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.9, config2.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(100, config2.getFlatJsonColumnMax());

        // Test 3: Default constructor
        FlatJsonConfig config3 = new FlatJsonConfig();
        Assertions.assertFalse(config3.getFlatJsonEnable());
        Assertions.assertEquals(Config.flat_json_null_factor, config3.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_sparsity_factory, config3.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(Config.flat_json_column_max, config3.getFlatJsonColumnMax());

        // Test 4: Copy constructor
        FlatJsonConfig config4 = new FlatJsonConfig(config1);
        Assertions.assertTrue(config4.getFlatJsonEnable());
        Assertions.assertEquals(0.1, config4.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, config4.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, config4.getFlatJsonColumnMax());
    }

    @Test
    public void testFlatJsonConfigBuildFromProperties() {
        // Test FlatJsonConfig.buildFromProperties method
        
        FlatJsonConfig config = new FlatJsonConfig();
        
        // Test 1: Build with flat_json.enable = false
        Map<String, String> properties1 = new HashMap<>();
        properties1.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "false");
        config.buildFromProperties(properties1);
        Assertions.assertFalse(config.getFlatJsonEnable());

        // Test 2: Build with flat_json.enable = true and other properties
        Map<String, String> properties2 = new HashMap<>();
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, "0.1");
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR, "0.8");
        properties2.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX, "50");
        config.buildFromProperties(properties2);
        
        Assertions.assertTrue(config.getFlatJsonEnable());
        Assertions.assertEquals(0.1, config.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, config.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, config.getFlatJsonColumnMax());
    }

    @Test
    public void testFlatJsonConfigSetters() {
        // Test FlatJsonConfig setter methods
        
        FlatJsonConfig config = new FlatJsonConfig();
        
        // Test setters
        config.setFlatJsonEnable(true);
        config.setFlatJsonNullFactor(0.1);
        config.setFlatJsonSparsityFactor(0.8);
        config.setFlatJsonColumnMax(50);
        
        Assertions.assertTrue(config.getFlatJsonEnable());
        Assertions.assertEquals(0.1, config.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, config.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, config.getFlatJsonColumnMax());
    }

    @Test
    public void testFlatJsonConfigToProperties() {
        // Test FlatJsonConfig.toProperties method

        // Test 1: When flat_json.enable is true, all properties should be present
        FlatJsonConfig config1 = new FlatJsonConfig(true, 0.1, 0.8, 50);
        Map<String, String> properties1 = config1.toProperties();

        Assertions.assertEquals("true", properties1.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE));
        Assertions.assertEquals("0.1", properties1.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));
        Assertions.assertEquals("0.8", properties1.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR));
        Assertions.assertEquals("50", properties1.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX));

        // Test 2: When flat_json.enable is false, only the enable property should be present
        FlatJsonConfig config2 = new FlatJsonConfig(false, 0.1, 0.8, 50);
        Map<String, String> properties2 = config2.toProperties();

        Assertions.assertEquals("false", properties2.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE));
        Assertions.assertNull(properties2.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));
        Assertions.assertNull(properties2.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR));
        Assertions.assertNull(properties2.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX));
    }

    @Test
    public void testTablePropertyCopyWithResidualFlatJsonProperties() {
        // Test the bug fix scenario:
        // 1. Table has flat JSON enabled with other properties set
        // 2. User sets flat_json.enable = false (properties may contain residual flat JSON properties)
        // 3. TableProperty.copy() should preserve a valid FlatJsonConfig and should not throw exception
        
        // Step 1: Create TableProperty with flat JSON enabled and other properties
        Map<String, String> initialProperties = new HashMap<>();
        initialProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        initialProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, "0.1");
        initialProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR, "0.8");
        initialProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX, "50");
        
        TableProperty originalProperty = new TableProperty(initialProperties);
        originalProperty.buildFlatJsonConfig();
        
        // Verify initial state
        FlatJsonConfig originalConfig = originalProperty.getFlatJsonConfig();
        Assertions.assertNotNull(originalConfig);
        Assertions.assertTrue(originalConfig.getFlatJsonEnable());
        Assertions.assertEquals(0.1, originalConfig.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, originalConfig.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, originalConfig.getFlatJsonColumnMax());
        
        // Step 2: Simulate setting flat_json.enable = false
        // This is what happens when setFlatJsonConfig() is called with enable=false
        // The toProperties() only returns flat_json.enable = false, but properties may still contain
        // residual flat JSON properties from previous configuration
        FlatJsonConfig disabledConfig = new FlatJsonConfig(false, 0.1, 0.8, 50);
        Map<String, String> disabledProperties = disabledConfig.toProperties();
        // Only flat_json.enable = false is returned
        Assertions.assertEquals("false", disabledProperties.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE));
        Assertions.assertNull(disabledProperties.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));
        
        // But the original properties may still contain residual flat JSON properties
        // This simulates the bug scenario where modifyTableProperties() doesn't remove old properties
        Map<String, String> propertiesWithResidual = new HashMap<>(originalProperty.getProperties());
        propertiesWithResidual.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "false");
        // Note: propertiesWithResidual still contains the old flat JSON properties
        
        // Step 3: Create a new TableProperty with residual properties and verify it doesn't throw
        TableProperty propertyWithResidual = new TableProperty(propertiesWithResidual);
        // This should not throw exception - buildFlatJsonConfig should be tolerant
        propertyWithResidual.buildFlatJsonConfig();
        
        FlatJsonConfig configWithResidual = propertyWithResidual.getFlatJsonConfig();
        Assertions.assertNotNull(configWithResidual);
        Assertions.assertFalse(configWithResidual.getFlatJsonEnable());
        // The residual factors are the user's configured values, so they are kept rather than reset.
        Assertions.assertEquals(0.1, configWithResidual.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, configWithResidual.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, configWithResidual.getFlatJsonColumnMax());
        
        // Step 4: Test TableProperty.copy()
        // This simulates what happens during SELECT query when table is copied
        TableProperty copiedProperty = propertyWithResidual.copy();
        Assertions.assertNotNull(copiedProperty);
        
        // Verify the copied property can build flat JSON config without exception
        FlatJsonConfig copiedConfig = copiedProperty.getFlatJsonConfig();
        Assertions.assertNotNull(copiedConfig);
        Assertions.assertFalse(copiedConfig.getFlatJsonEnable());
        Assertions.assertEquals(0.1, copiedConfig.getFlatJsonNullFactor(), 0.001);
        Assertions.assertEquals(0.8, copiedConfig.getFlatJsonSparsityFactor(), 0.001);
        Assertions.assertEquals(50, copiedConfig.getFlatJsonColumnMax());
    }

    @Test
    public void testDisabledFlatJsonFactorsSurviveImageReload() {
        // Regression test for the disabled-config durability bug.
        //
        // Disabling flat JSON must not throw away the factors the user configured: they stay in the
        // serialized properties map (FlatJsonConfig.toProperties() omits them while disabled, and
        // modifyTableProperties() only putAll()s, so the old keys survive), and re-enabling restores
        // them -- as long as the FE never reloads in between. buildFlatJsonConfig() runs on every
        // image load and every editlog replay, and it used to skip reading the factors whenever
        // flat_json.enable was false, resetting the in-memory config to the Config defaults. The next
        // ALTER ... SET ("flat_json.enable" = "true") then wrote those defaults back over the user's
        // values, so the same pair of statements produced a different table depending on whether an
        // FE restart or a failover happened between them.
        Map<String, String> tableProperties = new HashMap<>();
        tableProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        tableProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR, "0.4242");
        tableProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR, "0.7373");
        tableProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX, "77");
        tableProperties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_VERSION, "1");

        TableProperty tableProperty = new TableProperty(tableProperties);
        tableProperty.buildFlatJsonConfig();
        Assertions.assertEquals(0.4242, tableProperty.getFlatJsonConfig().getFlatJsonNullFactor(), 0.0001);

        // ALTER TABLE ... SET ("flat_json.enable" = "false"), as OlapTable.setFlatJsonConfig() applies it.
        FlatJsonConfig disabled = new FlatJsonConfig(tableProperty.getFlatJsonConfig());
        disabled.setFlatJsonEnable(false);
        disabled.incVersion();
        tableProperty.modifyTableProperties(disabled.toProperties());
        tableProperty.setFlatJsonConfig(disabled);

        // The factors are still persisted; only the rendering hides them while disabled.
        Assertions.assertEquals("0.4242",
                tableProperty.getProperties().get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));
        Assertions.assertEquals("0.7373",
                tableProperty.getProperties().get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR));
        Assertions.assertEquals("77",
                tableProperty.getProperties().get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX));

        // FE restart / editlog replay: gsonPostProcess() rebuilds the config from that same map.
        TableProperty reloaded = new TableProperty(tableProperty.getProperties());
        Assertions.assertDoesNotThrow(reloaded::gsonPostProcess);

        FlatJsonConfig reloadedConfig = reloaded.getFlatJsonConfig();
        Assertions.assertNotNull(reloadedConfig);
        Assertions.assertFalse(reloadedConfig.getFlatJsonEnable());
        Assertions.assertEquals(0.4242, reloadedConfig.getFlatJsonNullFactor(), 0.0001);
        Assertions.assertEquals(0.7373, reloadedConfig.getFlatJsonSparsityFactor(), 0.0001);
        Assertions.assertEquals(77, reloadedConfig.getFlatJsonColumnMax());

        // ALTER TABLE ... SET ("flat_json.enable" = "true") after the reload must restore the user's
        // factors, not overwrite the persisted values with the Config defaults.
        FlatJsonConfig reEnabled = new FlatJsonConfig(reloadedConfig);
        reEnabled.setFlatJsonEnable(true);
        Map<String, String> reEnabledProperties = reEnabled.toProperties();
        Assertions.assertEquals("0.4242",
                reEnabledProperties.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_NULL_FACTOR));
        Assertions.assertEquals("0.7373",
                reEnabledProperties.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_SPARSITY_FACTOR));
        Assertions.assertEquals("77",
                reEnabledProperties.get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_COLUMN_MAX));
    }

    @Test
    public void testZeroNullSlots() {
        // Off by default, including for a table whose properties predate flat_json.zero.null.slots.
        Map<String, String> properties = new HashMap<>();
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ENABLE, "true");
        TableProperty byDefault = new TableProperty(properties);
        byDefault.buildFlatJsonConfig();
        Assertions.assertFalse(byDefault.getFlatJsonConfig().getZeroNullSlots());
        TFlatJsonConfig tByDefault = byDefault.getFlatJsonConfig().toTFlatJsonConfig();
        Assertions.assertTrue(tByDefault.isSetZero_null_slots());
        Assertions.assertFalse(tByDefault.isZero_null_slots());

        // Turned on: written back to the properties map, kept across reloads and sent to the BE.
        properties.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ZERO_NULL_SLOTS, "true");
        TableProperty on = new TableProperty(properties);
        on.buildFlatJsonConfig();
        FlatJsonConfig config = on.getFlatJsonConfig();
        Assertions.assertTrue(config.getZeroNullSlots());
        Assertions.assertEquals("true",
                config.toProperties().get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ZERO_NULL_SLOTS));
        Assertions.assertTrue(config.toTFlatJsonConfig().isZero_null_slots());
        Assertions.assertTrue(new FlatJsonConfig(config).getZeroNullSlots());
        on.buildFlatJsonConfig();
        Assertions.assertEquals("true",
                on.getProperties().get(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ZERO_NULL_SLOTS));
        Assertions.assertTrue(on.getFlatJsonConfig().getZeroNullSlots());

        // A config journaled by an FE that does not know the field (a lake ALTER job) reads back as off.
        String json = GsonUtils.GSON.toJson(config);
        Assertions.assertTrue(GsonUtils.GSON.fromJson(json, FlatJsonConfig.class).getZeroNullSlots());
        String oldJson = json.replace(",\"zeroNullSlots\":true", "").replace("\"zeroNullSlots\":true,", "");
        Assertions.assertFalse(oldJson.contains("zeroNullSlots"), oldJson);
        Assertions.assertFalse(GsonUtils.GSON.fromJson(oldJson, FlatJsonConfig.class).getZeroNullSlots());

        // It needs flat_json.enable like the other tuning properties, and takes only true or false.
        Assertions.assertTrue(PropertyAnalyzer.containsFlatJsonTuningProperty(properties));
        Map<String, String> upperCase = new HashMap<>();
        upperCase.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ZERO_NULL_SLOTS, "TRUE");
        Assertions.assertTrue(PropertyAnalyzer.analyzeFlatJsonZeroNullSlots(upperCase));
        Map<String, String> illegal = new HashMap<>();
        illegal.put(PropertyAnalyzer.PROPERTIES_FLAT_JSON_ZERO_NULL_SLOTS, "yes");
        SemanticException e = Assertions.assertThrows(SemanticException.class,
                () -> PropertyAnalyzer.analyzeFlatJsonZeroNullSlots(illegal));
        Assertions.assertTrue(e.getMessage().contains("Illegal flat json zero null slots: yes"), e.getMessage());
    }
}
