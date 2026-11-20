package calm;

import calm.io.IcebergScores;
import calm.model.ScoredPoint;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.Table;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.FlinkSource;
import org.apache.iceberg.hadoop.HadoopTables;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IcebergScoresTest {

    @TempDir
    Path dir;

    static ScoredPoint point(String series, long ts) {
        ScoredPoint p = new ScoredPoint();
        p.runId = "r1";
        p.seriesId = series;
        p.ts = ts;
        p.actual = ts * 0.5;
        p.point = ts % 7 == 0 ? Double.NaN : ts;
        p.q20 = -2; p.q30 = -1; p.q70 = 1; p.q80 = 2;
        p.lo = -4.5; p.hi = 4.5;
        p.score = ts % 10 == 0 ? 1.25 : 0.0;
        p.isAnomaly = p.score > 0;
        p.modelVersion = "base";
        p.windowStart = ts - ts % 128;
        return p;
    }

    @Test
    void toRowMapsEveryColumnAndNaNPointToNull() {
        RowData r = IcebergScores.toRow(point("a", 10));
        assertEquals(15, r.getArity());
        assertEquals("r1", r.getString(0).toString());
        assertEquals("a", r.getString(1).toString());
        assertEquals(10L, r.getLong(2));
        assertEquals(5.0, r.getDouble(3));
        assertEquals(10.0, r.getDouble(4));
        assertEquals(1.25, r.getDouble(11));
        assertTrue(r.getBoolean(12));
        assertEquals("base", r.getString(13).toString());
        assertEquals(0L, r.getLong(14));
        assertTrue(IcebergScores.toRow(point("a", 14)).isNullAt(4));   // NaN point -> null
    }

    @Test
    void boundedStreamIsCommittedExactlyOnceAndReadsBack() throws Exception {
        String warehouse = dir.toUri().toString();
        List<ScoredPoint> pts = new ArrayList<>();
        for (long t = 0; t < 150; t++) {
            pts.add(point("a", t));
            pts.add(point("b", t));
        }
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.enableCheckpointing(100);
        IcebergScores.sink(env.fromData(pts), warehouse);
        env.execute("iceberg-scores-test");

        String location = IcebergScores.tableLocation(warehouse);
        Table table = new HadoopTables(new Configuration()).load(location);
        assertEquals("300", table.currentSnapshot().summary().get("total-records"));
        assertEquals(IcebergScores.SCHEMA.asStruct(), table.schema().asStruct());
        assertFalse(table.spec().isUnpartitioned());

        StreamExecutionEnvironment readEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        readEnv.setParallelism(1);
        Set<String> keys = new HashSet<>();
        int rows = 0;
        try (CloseableIterator<RowData> it = FlinkSource.forRowData()
                .env(readEnv)
                .tableLoader(TableLoader.fromHadoopTable(location, new Configuration()))
                .streaming(false)
                .build()
                .executeAndCollect()) {
            while (it.hasNext()) {
                RowData r = it.next();
                rows++;
                assertTrue(keys.add(r.getString(1) + "/" + r.getLong(2)), "duplicate row");
                if (r.getLong(2) == 14) {
                    assertNull(r.isNullAt(4) ? null : r.getDouble(4));
                }
            }
        }
        assertEquals(300, rows);

        // A second job appending the same run adds rows: the table itself does not dedup, which is
        // why exactly-once has to come from the sink.
        StreamExecutionEnvironment again = StreamExecutionEnvironment.getExecutionEnvironment();
        again.setParallelism(1);
        again.enableCheckpointing(100);
        IcebergScores.sink(again.fromData(pts.subList(0, 10)), warehouse);
        again.execute("iceberg-scores-test-2");
        table.refresh();
        assertEquals("310", table.currentSnapshot().summary().get("total-records"));
    }
}
