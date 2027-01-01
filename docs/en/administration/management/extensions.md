---
sidebar_position: 140
displayed_sidebar: docs
description: "Static Extensions are StarRocks FE’s extension modules that allow you to add new features or optimize existing functionality without modifying the core code."
products: [oss, enterprise, anywhere]
---

# Develop Static Extensions

Static Extensions are StarRocks FE’s extension modules that allow you to add new features or optimize existing functionality without modifying the core code. Compared to dynamic plugins, static extensions are automatically loaded at system startup and provide more registrable extension points, covering the system’s core modules.

This feature is supported from v4.1 onwards.

## Usage

The following example demonstrates how to develop a static extension.

### Prerequisites

Prepare StarRocks FE development environment as follows:

```xml
<plugin>
    <groupId>org.apache.maven.plugins</groupId>
    <artifactId>maven-jar-plugin</artifactId>
    <version>3.3.0</version>
    <executions>
        <!-- Core jar -->
        <execution>
            <id>default-jar</id>
            <phase>package</phase>
            <goals>
                <goal>jar</goal>
            </goals>
            <configuration>
                <excludes>
                    <exclude>${your_extension_directory}/**</exclude>
                </excludes>
            </configuration>
        </execution>
        <!-- Extension jar -->
        <execution>
            <id>build-ext-jar</id>
            <phase>package</phase>
            <goals>
                <goal>jar</goal>
            </goals>
            <configuration>
                <finalName>${your_extension_name}</finalName>
                <includes>
                    <include>${your_extension_directory}/**</include>
                </includes>
                <!-- StarRocks will only load the ext.jar -->
                <classifier>ext</classifier>
            </configuration>
        </execution>
    </executions>
</plugin>
```

### Extension entry point

```java
@SRModule(name = "extension_name")
public class MultiWarehouseExtension implements StarRocksExtension {
    @Override
    public void onLoad(ExtensionContext ctx) {
        // Register your own class or perform other initialization
        ctx.register(WarehouseManager.class, new MyWarehouseManager());
        ...
    }
}

```

### External catalog access control

To provide custom access control for an external catalog, register an `AccessControllerFactory` capability:

```java
@SRModule(name = "custom_access_control")
public class CustomAccessControlExtension implements StarRocksExtension {
    @Override
    public void onLoad(ExtensionContext ctx) {
        ctx.register(AccessControllerFactory.class,
                connectorContext -> new CustomAccessController(connectorContext));
    }
}

class CustomAccessController extends ExternalAccessController {
    CustomAccessController(ConnectorContext context) {
    }
}
```

Install the same static extension on every FE before setting `catalog.access.control` to `extension`.
When a follower FE replays `ALTER CATALOG` for a catalog it has already initialized, it calls the factory
to replace the access controller using the updated catalog properties.

Catalog initialization fails if the extension has not registered an `AccessControllerFactory` or if the factory
returns `null`.

#### Select a controller from catalog properties

A static extension registers one factory capability per FE. To select a controller for each catalog, use a custom
catalog property. The factory receives the complete property map through `ConnectorContext`.

```sql
CREATE EXTERNAL CATALOG external_catalog
PROPERTIES (
    "type" = "iceberg",
    "iceberg.catalog.type" = "hive",
    "hive.metastore.uris" = "thrift://metastore.example.com:9083",
    "catalog.access.control" = "extension",
    "extension.access.control.type" = "example-a"
);
```

```java
ctx.register(AccessControllerFactory.class, connectorContext -> {
    String type = connectorContext.getProperties().get("extension.access.control.type");
    return switch (type) {
        case "example-a" -> new ExampleAAccessController(connectorContext);
        case "example-b" -> new ExampleBAccessController(connectorContext);
        default -> throw new IllegalArgumentException("Unknown extension access-control type: " + type);
    };
});
```

### Logs

After building the extension, place the `${your_extension_name}-ext.jar` file into the `Config.ext_dir` directory (default is `FE/lib`), and then restart the FE.

Example FE logs after startup are as follows:

```sh
2025-12-26 12:47:46.047+08:00 INFO (main|1) [ExtensionManager.loadExtensionsFromDir():39] start to load extensions
2025-12-26 12:47:46.152+08:00 INFO (main|1) [ExtensionManager.loadExtensions():63] Loaded extension: extension_name
2025-12-26 12:47:46.152+08:00 INFO (main|1) [ExtensionManager.loadExtensionsFromDir():42] all extensions loaded finished
```

- `start to load extensions`: FE has started scanning the extension directory.
- `Loaded extension: extension_name`: The extension was successfully loaded.
- `all extensions loaded finished`: All extensions in the directory have been loaded.
