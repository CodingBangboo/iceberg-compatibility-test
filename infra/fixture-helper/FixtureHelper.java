/*
 * Pinned Java fixture helper.
 *
 * Gate 8's own criterion contemplates this: "prove actual position/equality delete or
 * DV representation using Spark and, if necessary, a pinned Java fixture helper."
 * Spark SQL cannot write an equality delete -- it rewrites position deletes instead --
 * so the equality-delete obligation (G07) had no route through the client axis alone.
 * Several V4 draft features are out of Spark's reach for the same reason.
 *
 * PROVENANCE. This compiles and runs against the SAME checksum-attested client jars
 * that the client version axis uses, not a separate dependency tree. Iceberg's own
 * `org.apache.iceberg.*` packages are not relocated in the Spark runtime jar (Spark
 * has to find SparkCatalog by name), so the public API is reachable from it directly.
 * That means a fixture written here is built by exactly the release under test, and
 * `--release` selects which one.
 *
 * SCOPE. This writes fixtures Spark cannot. It is NOT an oracle and never decides
 * whether Iceberg behaved correctly: it reports what the Iceberg API did, and the
 * Python harness verifies the result independently from object storage. Keeping the
 * writer and the checker apart is the point -- a helper that both produced and graded
 * a fixture would be checking its own work.
 *
 * Every command prints exactly one JSON object to stdout. Failures are reported as
 * JSON with the exception type and message rather than a stack trace on stderr and a
 * non-zero exit, because "this release cannot do X" is frequently the finding.
 */

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.EqualityDeleteWriter;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;

public final class FixtureHelper {

  public static void main(String[] args) {
    Map<String, String> opts = parseArgs(args);
    String command = opts.getOrDefault("command", "capabilities");
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("command", command);
    out.put("helper_version", "3");
    try {
      switch (command) {
        case "equality-delete":
          out.putAll(equalityDelete(opts));
          break;
        case "nonmonotonic-timestamp":
          out.putAll(nonMonotonicTimestamp(opts));
          break;
        case "capabilities":
          out.putAll(capabilities());
          break;
        case "add-column":
          out.putAll(addColumn(opts));
          break;
        case "snapshot-timestamp":
          out.putAll(snapshotTimestamp(opts));
          break;
        default:
          out.put("status", "USAGE_ERROR");
          out.put("message", "unknown command: " + command);
      }
    } catch (Throwable t) {
      // A rejection by Iceberg is evidence, not a crash. Report it as data.
      out.put("status", "EXCEPTION");
      out.put("exception_type", t.getClass().getName());
      out.put("exception_message", String.valueOf(t.getMessage()));
      Throwable cause = t.getCause();
      if (cause != null && cause != t) {
        out.put("cause_type", cause.getClass().getName());
        out.put("cause_message", String.valueOf(cause.getMessage()));
      }
    }
    System.out.println(toJson(out));
  }

  // ---------------------------------------------------------------- catalog

  private static RESTCatalog catalog(Map<String, String> opts) {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogProperties.URI, opts.getOrDefault("rest-uri", "http://rest:8181"));
    props.put(CatalogProperties.WAREHOUSE_LOCATION,
        opts.getOrDefault("warehouse", "s3://warehouse/"));
    props.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO");
    props.put("s3.endpoint", opts.getOrDefault("s3-endpoint", "http://object-store:9000"));
    props.put("s3.path-style-access", "true");
    props.put("s3.access-key-id", opts.getOrDefault("access-key", "admin"));
    props.put("s3.secret-access-key", opts.getOrDefault("secret-key", "password"));
    props.put("client.region", opts.getOrDefault("region", "us-east-1"));
    RESTCatalog catalog = new RESTCatalog();
    catalog.initialize("ic", props);
    return catalog;
  }

  private static Table loadTable(Map<String, String> opts, RESTCatalog catalog) {
    String namespace = require(opts, "namespace");
    String name = require(opts, "table");
    return catalog.loadTable(TableIdentifier.of(Namespace.of(namespace), name));
  }

  // ----------------------------------------------------------- add column

  /**
   * Add one optional column of a type Spark SQL cannot express, through the Iceberg
   * schema API of the release under test (D20 Step 5): ``uuid`` (Spark has no UUID type
   * and never produces one) and ``unknown`` (V3; no Spark DDL creates it).
   *
   * Only the two types named here are accepted; anything else is a USAGE_ERROR rather
   * than a guess. The result reports the field id and type Iceberg assigned; the Python
   * harness re-reads metadata.json to verify it independently.
   */
  private static Map<String, Object> addColumn(Map<String, String> opts) {
    Map<String, Object> out = new LinkedHashMap<>();
    String column = require(opts, "column");
    String typeName = require(opts, "type");
    org.apache.iceberg.types.Type type;
    switch (typeName) {
      case "uuid":
        type = Types.UUIDType.get();
        break;
      case "unknown":
        type = Types.UnknownType.get();
        break;
      default:
        out.put("status", "USAGE_ERROR");
        out.put("message", "add-column supports only uuid and unknown, got " + typeName);
        return out;
    }
    RESTCatalog catalog = catalog(opts);
    Table table = loadTable(opts, catalog);
    table.updateSchema().addColumn(column, type).commit();
    table.refresh();
    Types.NestedField field = table.schema().findField(column);
    out.put("status", "OK");
    out.put("column", column);
    out.put("field_id", field.fieldId());
    out.put("type", field.type().toString());
    out.put("format_version", ((org.apache.iceberg.HasTableOperations) table)
        .operations().current().formatVersion());
    return out;
  }

  // ------------------------------------------------------- equality deletes

  /**
   * Write a genuine EQUALITY delete file and commit it.
   *
   * Spark SQL will not produce one: given `DELETE FROM t WHERE id = 4` it plans a
   * position delete or a copy-on-write rewrite. The equality-delete representation is
   * therefore unreachable from the client axis, which is what blocked G07.
   *
   * The delete is keyed on one or more columns by field id. Nothing here asserts the
   * outcome; the harness re-reads the table and the warehouse to decide.
   */
  private static Map<String, Object> equalityDelete(Map<String, String> opts)
      throws IOException {
    Map<String, Object> out = new LinkedHashMap<>();
    RESTCatalog catalog = catalog(opts);
    Table table = loadTable(opts, catalog);

    String[] keyColumns = require(opts, "equality-columns").split(",");
    Schema deleteSchema = table.schema().select(keyColumns);
    List<Integer> fieldIds = new ArrayList<>();
    for (Types.NestedField field : deleteSchema.columns()) {
      fieldIds.add(field.fieldId());
    }

    // The values to delete, as `col=value` groups separated by `;`.
    //   --values "id=4"            one row
    //   --values "id=4;id=3"       two rows
    List<Record> deleteRows = new ArrayList<>();
    for (String group : require(opts, "values").split(";")) {
      GenericRecord record = GenericRecord.create(deleteSchema);
      for (String pair : group.split(",")) {
        int eq = pair.indexOf('=');
        String column = pair.substring(0, eq).trim();
        String raw = pair.substring(eq + 1).trim();
        record.setField(column, coerce(deleteSchema, column, raw));
      }
      deleteRows.add(record);
    }

    PartitionSpec spec = table.spec();
    if (spec.isPartitioned()) {
      // A partitioned equality delete needs a partition tuple, which this helper does
      // not construct. Refusing is better than writing an unpartitioned delete into a
      // partitioned table and calling it a pass.
      out.put("status", "UNSUPPORTED_BY_HELPER");
      out.put("message",
          "table is partitioned (" + spec + "); this helper writes unpartitioned "
              + "equality deletes only. Not attempted rather than attempted wrongly.");
      return out;
    }

    String location = table.locationProvider()
        .newDataLocation("eq-deletes-" + UUID.randomUUID() + ".parquet");
    OutputFile output = table.io().newOutputFile(location);

    EqualityDeleteWriter<Record> writer = Parquet.writeDeletes(output)
        .forTable(table)
        .rowSchema(deleteSchema)
        .createWriterFunc(GenericParquetWriter::create)
        .equalityFieldIds(fieldIds)
        .overwrite()
        .withSpec(PartitionSpec.unpartitioned())
        .buildEqualityWriter();
    try {
      for (Record row : deleteRows) {
        writer.write(row);
      }
    } finally {
      writer.close();
    }

    DeleteFile deleteFile = writer.toDeleteFile();
    long snapshotBefore = table.currentSnapshot() == null
        ? -1L : table.currentSnapshot().snapshotId();
    table.newRowDelta().addDeletes(deleteFile).commit();
    table.refresh();
    Snapshot after = table.currentSnapshot();

    out.put("status", "OK");
    out.put("format_version", ((org.apache.iceberg.HasTableOperations) table)
        .operations().current().formatVersion());
    out.put("equality_field_ids", fieldIds);
    out.put("equality_columns", String.join(",", keyColumns));
    out.put("delete_rows_written", deleteRows.size());
    out.put("delete_file_path", String.valueOf(deleteFile.path()));
    out.put("delete_file_content", String.valueOf(deleteFile.content()));
    out.put("delete_file_format", String.valueOf(deleteFile.format()));
    out.put("delete_file_record_count", deleteFile.recordCount());
    out.put("snapshot_before", snapshotBefore);
    out.put("snapshot_after", after == null ? -1L : after.snapshotId());
    out.put("snapshot_operation", after == null ? null : after.operation());
    out.put("note",
        "written by the Iceberg Java API; the harness verifies the result "
            + "independently from object storage");
    return out;
  }

  // ------------------------------------------------- V4-F02 monotonic check

  /**
   * Probe V4-F02: v4 requires a snapshot timestamp strictly greater than its parent's.
   *
   * Spark cannot produce an out-of-order timestamp naturally, so the rejection path is
   * unreachable from the client axis. Reaching it needs a snapshot committed with a
   * crafted timestamp, which the public API does not expose -- `addSnapshot` is
   * internal to TableMetadata.
   *
   * This command therefore REPORTS WHAT IT CAN REACH rather than pretending to test
   * the rejection: whether the enforcing constant exists in this release at all. A
   * probe that cannot reach its subject says so.
   */
  private static Map<String, Object> nonMonotonicTimestamp(Map<String, String> opts) {
    Map<String, Object> out = new LinkedHashMap<>();
    boolean constantPresent;
    String detail;
    try {
      Class<?> metadata = Class.forName("org.apache.iceberg.TableMetadata");
      java.lang.reflect.Field field =
          metadata.getDeclaredField("MIN_FORMAT_VERSION_MONOTONIC_TIMESTAMPS");
      field.setAccessible(true);
      constantPresent = true;
      detail = "MIN_FORMAT_VERSION_MONOTONIC_TIMESTAMPS = " + field.get(null);
    } catch (ClassNotFoundException | NoSuchFieldException e) {
      constantPresent = false;
      detail = "MIN_FORMAT_VERSION_MONOTONIC_TIMESTAMPS not present in this release";
    } catch (IllegalAccessException e) {
      constantPresent = true;
      detail = "constant present but not readable: " + e.getMessage();
    }
    out.put("status", constantPresent ? "ENFORCEMENT_PRESENT" : "ENFORCEMENT_ABSENT");
    out.put("constant_present", constantPresent);
    out.put("detail", detail);
    out.put("rejection_path_exercised", false);
    out.put("why_not",
        "committing a snapshot with a crafted non-monotonic timestamp requires "
            + "TableMetadata.addSnapshot, which is not public API. This probe "
            + "establishes only whether the enforcing constant exists in the release "
            + "on the classpath. It is NOT a test of the rejection behaviour and must "
            + "not be reported as one.");
    return out;
  }

  // ------------------------------------------- V4-F02 snapshot timestamp order

  /**
   * Commit one child of the current snapshot whose timestamp is the parent's plus
   * {@code --offset-ms} (negative: earlier than its parent). Step 8, D-P4-4.
   *
   * <p>V4-F02: format 4 requires a snapshot's timestamp to be strictly after its
   * parent's (spec.md lines 1346, 2436-2437). Spark never produces an out-of-order
   * timestamp, so the rejection path is unreachable from the client axis. It IS
   * reachable through public API only: {@code SnapshotParser.toJson/fromJson} (public
   * class), {@code TableMetadata.buildFrom(base).setBranchSnapshot(child, "main")} and
   * {@code TableOperations.commit(base, updated)} via {@code HasTableOperations}. No
   * Iceberg code is added or bypassed: whatever check a release has runs where that
   * release puts it (the builder in the client, or the REST server applying the
   * AddSnapshot update).
   *
   * <p>The child is a copy of the parent's JSON with a new id, the parent as parent,
   * the next sequence number, the table's next row id (V3+), zero added rows and an
   * "append" summary marked as written by this helper. It references the parent's own
   * manifest list, so the table's data is unchanged: the only new fact is the
   * timestamp. The harness verifies the result independently from metadata.json.
   */
  private static Map<String, Object> snapshotTimestamp(Map<String, String> opts) {
    Map<String, Object> out = new LinkedHashMap<>();
    long offset = Long.parseLong(require(opts, "offset-ms"));
    RESTCatalog catalog = catalog(opts);
    Table table = loadTable(opts, catalog);
    TableOperations ops = ((HasTableOperations) table).operations();
    TableMetadata base = ops.current();
    Snapshot parent = base.currentSnapshot();
    out.put("format_version", base.formatVersion());
    if (parent == null) {
      out.put("status", "USAGE_ERROR");
      out.put("message", "the table has no current snapshot to be a parent");
      return out;
    }
    long childId = ops.newSnapshotId();
    long childTs = parent.timestampMillis() + offset;
    String json = SnapshotParser.toJson(parent);
    json = setNumber(json, "snapshot-id", childId);
    json = setNumber(json, "parent-snapshot-id", parent.snapshotId());
    json = setNumber(json, "timestamp-ms", childTs);
    json = setNumber(json, "sequence-number", base.lastSequenceNumber() + 1);
    if (base.formatVersion() >= 3) {
      json = setNumber(json, "first-row-id", base.nextRowId());
      json = setNumber(json, "added-rows", 0L);
    }
    json = json.replaceFirst("\"summary\":\\{[^}]*\\}",
        "\"summary\":{\"operation\":\"append\",\"fixture-helper\":\"snapshot-timestamp\"}");
    Snapshot child = SnapshotParser.fromJson(json);
    out.put("parent_snapshot_id", parent.snapshotId());
    out.put("parent_timestamp_ms", parent.timestampMillis());
    out.put("child_snapshot_id", childId);
    out.put("child_timestamp_ms", childTs);
    out.put("offset_ms", offset);
    // Either call may refuse; main() reports the exception type and message as data.
    TableMetadata updated = TableMetadata.buildFrom(base).setBranchSnapshot(child, "main").build();
    ops.commit(base, updated);
    out.put("status", "OK");
    return out;
  }

  /** Set (or add) one numeric top-level field of a compact JSON object. */
  private static String setNumber(String json, String key, long value) {
    String pattern = "\"" + java.util.regex.Pattern.quote(key) + "\":-?\\d+";
    String replacement = "\"" + key + "\":" + value;
    if (java.util.regex.Pattern.compile(pattern).matcher(json).find()) {
      return json.replaceFirst(pattern, java.util.regex.Matcher.quoteReplacement(replacement));
    }
    return "{" + replacement + "," + json.substring(1);
  }

  // ------------------------------------------------------------ capabilities

  /** Which helper routes are usable against the jars actually on the classpath. */
  private static Map<String, Object> capabilities() {
    Map<String, Object> out = new LinkedHashMap<>();
    Map<String, Object> present = new LinkedHashMap<>();
    String[][] probes = {
        {"equality_delete_writer", "org.apache.iceberg.deletes.EqualityDeleteWriter"},
        {"generic_parquet_writer", "org.apache.iceberg.data.parquet.GenericParquetWriter"},
        {"rest_catalog", "org.apache.iceberg.rest.RESTCatalog"},
        {"s3_file_io", "org.apache.iceberg.aws.s3.S3FileIO"},
        {"root_manifest_producer", "org.apache.iceberg.RootManifestProducer"},
        {"column_file", "org.apache.iceberg.ColumnFile"},
        {"geo_bound_struct", "org.apache.iceberg.GeoBoundStruct"},
        {"tracked_file", "org.apache.iceberg.TrackedFile"},
        {"content_stats", "org.apache.iceberg.ContentStats"},
        {"location_util", "org.apache.iceberg.util.LocationUtil"},
    };
    for (String[] probe : probes) {
      boolean found;
      try {
        Class.forName(probe[1]);
        found = true;
      } catch (Throwable t) {
        found = false;
      }
      present.put(probe[0], found);
    }
    out.put("status", "OK");
    out.put("classes_present", present);
    out.put("iceberg_version", versionString());
    out.put("note",
        "class presence on the classpath, not a statement that the feature works");
    return out;
  }

  private static String versionString() {
    try {
      Class<?> version = Class.forName("org.apache.iceberg.util.Util");
      return String.valueOf(version.getPackage().getImplementationVersion());
    } catch (Throwable t) {
      return "unknown";
    }
  }

  // ------------------------------------------------------------------ utils

  private static Object coerce(Schema schema, String column, String raw) {
    Types.NestedField field = schema.findField(column);
    if (field == null) {
      throw new IllegalArgumentException("no such column in delete schema: " + column);
    }
    if ("null".equalsIgnoreCase(raw)) {
      return null;
    }
    switch (field.type().typeId()) {
      case INTEGER:
        return Integer.valueOf(raw);
      case LONG:
        return Long.valueOf(raw);
      case FLOAT:
        return Float.valueOf(raw);
      case DOUBLE:
        return Double.valueOf(raw);
      case BOOLEAN:
        return Boolean.valueOf(raw);
      default:
        return raw;
    }
  }

  private static String require(Map<String, String> opts, String key) {
    String value = opts.get(key);
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException("missing required option --" + key);
    }
    return value;
  }

  private static Map<String, String> parseArgs(String[] args) {
    Map<String, String> opts = new LinkedHashMap<>();
    if (args.length > 0 && !args[0].startsWith("--")) {
      opts.put("command", args[0].toLowerCase(Locale.ROOT));
    }
    for (int i = 0; i < args.length; i++) {
      if (args[i].startsWith("--") && i + 1 < args.length) {
        opts.put(args[i].substring(2), args[i + 1]);
        i++;
      }
    }
    return opts;
  }

  private static String toJson(Object value) {
    StringBuilder sb = new StringBuilder();
    writeJson(sb, value);
    return sb.toString();
  }

  @SuppressWarnings("unchecked")
  private static void writeJson(StringBuilder sb, Object value) {
    if (value == null) {
      sb.append("null");
    } else if (value instanceof Map) {
      sb.append('{');
      boolean first = true;
      for (Map.Entry<String, Object> e : ((Map<String, Object>) value).entrySet()) {
        if (!first) {
          sb.append(',');
        }
        first = false;
        writeString(sb, e.getKey());
        sb.append(':');
        writeJson(sb, e.getValue());
      }
      sb.append('}');
    } else if (value instanceof Iterable) {
      sb.append('[');
      boolean first = true;
      for (Object item : (Iterable<Object>) value) {
        if (!first) {
          sb.append(',');
        }
        first = false;
        writeJson(sb, item);
      }
      sb.append(']');
    } else if (value instanceof Number || value instanceof Boolean) {
      sb.append(value);
    } else {
      writeString(sb, String.valueOf(value));
    }
  }

  private static void writeString(StringBuilder sb, String s) {
    sb.append('"');
    for (int i = 0; i < s.length(); i++) {
      char c = s.charAt(i);
      switch (c) {
        case '"': sb.append("\\\""); break;
        case '\\': sb.append("\\\\"); break;
        case '\n': sb.append("\\n"); break;
        case '\r': sb.append("\\r"); break;
        case '\t': sb.append("\\t"); break;
        default:
          if (c < 0x20) {
            sb.append(String.format("\\u%04x", (int) c));
          } else {
            sb.append(c);
          }
      }
    }
    sb.append('"');
  }

  private FixtureHelper() {}
}
