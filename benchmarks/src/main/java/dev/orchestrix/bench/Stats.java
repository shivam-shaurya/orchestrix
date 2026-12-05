package dev.orchestrix.bench;

import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;

/** Descriptive statistics with nearest-rank percentiles. Empty input gives n = 0 and NaN values. */
record Stats(int n, double mean, double p50, double p95, double p99, double max, double min) {

    static Stats of(Collection<? extends Number> values) {
        double[] v = values.stream().mapToDouble(Number::doubleValue).sorted().toArray();
        if (v.length == 0) {
            return new Stats(0, Double.NaN, Double.NaN, Double.NaN, Double.NaN, Double.NaN, Double.NaN);
        }
        return new Stats(v.length, Arrays.stream(v).average().orElse(Double.NaN), rank(v, 50), rank(v, 95), rank(v, 99),
                v[v.length - 1], v[0]);
    }

    private static double rank(double[] sorted, double p) {
        int index = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(sorted.length - 1, index))];
    }

    Map<String, Object> toMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("n", n);
        m.put("mean", round(mean));
        m.put("p50", round(p50));
        m.put("p95", round(p95));
        m.put("p99", round(p99));
        m.put("max", round(max));
        m.put("min", round(min));
        return m;
    }

    static Object round(double v) {
        return Double.isNaN(v) ? null : Math.round(v * 10.0) / 10.0;
    }
}
