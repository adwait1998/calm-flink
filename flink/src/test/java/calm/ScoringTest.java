package calm;

import calm.ops.GapFill;
import calm.ops.Scoring;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/** Hand-computed cases shared with bench/tests/test_scoring.py. */
class ScoringTest {
    @Test
    void bandMatchesPythonInterp() {
        double[] b = Scoring.band(1, 3, 7, 9);           // Q1 = 2, Q3 = 8, IQR = 6
        assertArrayEquals(new double[] {-7.0, 17.0, 6.0}, b);
    }

    @Test
    void scoreInsideAndOutside() {
        assertEquals(0.0, Scoring.score(5, -7, 17, 6));
        assertEquals(0.0, Scoring.score(17, -7, 17, 6));
        assertEquals(0.5, Scoring.score(20, -7, 17, 6));
        assertEquals(0.5, Scoring.score(-10, -7, 17, 6));
        assertFalse(Scoring.isAnomaly(17.0, -7, 17));
        assertTrue(Scoring.isAnomaly(17.0001, -7, 17));
    }

    @Test
    void zeroIqrUsesFloor() {
        double[] b = Scoring.band(5, 5, 5, 5);
        assertEquals(0.0, Scoring.score(5, b[0], b[1], b[2]));
        assertEquals(1.0 / Scoring.IQR_FLOOR, Scoring.score(6, b[0], b[1], b[2]), 1e-3);
    }

    @Test
    void gapFillInteriorLeadingTrailing() {
        double[] v = {0, 0, 2, 0, 0, 8, 0};
        boolean[] present = {false, false, true, false, false, true, false};
        assertEquals(5, GapFill.fill(v, present));
        assertArrayEquals(new double[] {2, 2, 2, 4, 6, 8, 8}, v, 1e-12);
    }

    @Test
    void gapFillNoGaps() {
        double[] v = {1, 2, 3};
        assertEquals(0, GapFill.fill(v, new boolean[] {true, true, true}));
        assertArrayEquals(new double[] {1, 2, 3}, v);
    }

    @Test
    void gapFillRejectsEmpty() {
        assertThrows(IllegalArgumentException.class, () -> GapFill.fill(new double[2], new boolean[2]));
    }
}
