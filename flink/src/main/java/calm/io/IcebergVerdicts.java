package calm.io;

import calm.model.Verdict;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.types.Types;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

/** The {@code calm.verdicts} Iceberg table: one row per judged point, with the judge's reasoning. */
public final class IcebergVerdicts {
    private IcebergVerdicts() {}

    public static final Schema SCHEMA = new Schema(
            required(1, "run_id", Types.StringType.get()),
            required(2, "series_id", Types.StringType.get()),
            required(3, "ts", Types.LongType.get()),
            required(4, "actual", Types.DoubleType.get()),
            required(5, "predicted", Types.DoubleType.get()),
            required(6, "lo", Types.DoubleType.get()),
            required(7, "hi", Types.DoubleType.get()),
            required(8, "score", Types.DoubleType.get()),
            required(9, "decision", Types.StringType.get()),
            required(10, "confidence", Types.DoubleType.get()),
            optional(11, "reasoning", Types.StringType.get()),
            required(12, "cache_hit", Types.BooleanType.get()),
            required(13, "parse_failed", Types.BooleanType.get()),
            required(14, "budget_exhausted", Types.BooleanType.get()),
            required(15, "judge_failed", Types.BooleanType.get()),
            required(16, "refused", Types.BooleanType.get()),
            required(17, "before_count", Types.IntegerType.get()),
            required(18, "after_count", Types.IntegerType.get()),
            optional(19, "judge_model", Types.StringType.get()),
            optional(20, "prompt_version", Types.StringType.get()),
            required(21, "input_tokens", Types.LongType.get()),
            required(22, "output_tokens", Types.LongType.get()),
            required(23, "usd", Types.DoubleType.get()),
            required(24, "latency_ms", Types.LongType.get()),
            optional(25, "model_version", Types.StringType.get()),
            optional(26, "error", Types.StringType.get()));

    public static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("run_id").build();
    public static final RowType ROW_TYPE = FlinkSchemaUtil.convert(SCHEMA);

    private static StringData str(String s) {
        return s == null || s.isEmpty() ? null : StringData.fromString(s);
    }

    public static RowData toRow(Verdict v) {
        GenericRowData r = new GenericRowData(26);
        r.setField(0, StringData.fromString(v.runId));
        r.setField(1, StringData.fromString(v.seriesId));
        r.setField(2, v.ts);
        r.setField(3, v.actual);
        r.setField(4, v.predicted);
        r.setField(5, v.lo);
        r.setField(6, v.hi);
        r.setField(7, v.score);
        r.setField(8, StringData.fromString(v.decision == null ? Verdict.REMOVE : v.decision));
        r.setField(9, v.confidence);
        r.setField(10, str(v.reasoning));
        r.setField(11, v.cacheHit);
        r.setField(12, v.parseFailed);
        r.setField(13, v.budgetExhausted);
        r.setField(14, v.judgeFailed);
        r.setField(15, v.refused);
        r.setField(16, v.beforeCount);
        r.setField(17, v.afterCount);
        r.setField(18, str(v.judgeModel));
        r.setField(19, str(v.promptVersion));
        r.setField(20, v.inputTokens);
        r.setField(21, v.outputTokens);
        r.setField(22, v.usd);
        r.setField(23, v.latencyMs);
        r.setField(24, str(v.modelVersion));
        r.setField(25, str(v.error));
        return r;
    }

    public static void sink(DataStream<Verdict> verdicts, String warehouse) {
        Configuration conf = new Configuration();
        String location = IcebergTables.location(warehouse, "verdicts");
        IcebergTables.ensure(location, SCHEMA, SPEC, conf);
        DataStream<RowData> rows = verdicts
                .map(IcebergVerdicts::toRow, InternalTypeInfo.of(ROW_TYPE))
                .name("verdicts-to-rows").uid("verdicts-to-rows");
        IcebergTables.append(rows, location, conf, "sink-iceberg-verdicts");
    }
}
