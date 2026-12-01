package kafdrop.metrics;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

final class MetricRateFormatterTest {
  @Test
  void formatsCompactRatesMatchingCmakStyle() {
    assertEquals("0.00", MetricRateFormatter.formatCompact(0.0));
    assertEquals("0.12", MetricRateFormatter.formatCompact(0.123));
    assertEquals("42.50", MetricRateFormatter.formatCompact(42.5));
    assertEquals("999.90", MetricRateFormatter.formatCompact(999.9));
    assertEquals("1k", MetricRateFormatter.formatCompact(999.999));
    assertEquals("1.6k", MetricRateFormatter.formatCompact(1_600.0));
    assertEquals("1.7k", MetricRateFormatter.formatCompact(1_700.0));
    assertEquals("3k", MetricRateFormatter.formatCompact(3_000.0));
    assertEquals("12.5k", MetricRateFormatter.formatCompact(12_500.0));
    assertEquals("799k", MetricRateFormatter.formatCompact(799_200.0));
    assertEquals("811k", MetricRateFormatter.formatCompact(811_000.0));
    assertEquals("821k", MetricRateFormatter.formatCompact(821_000.0));
    assertEquals("858k", MetricRateFormatter.formatCompact(858_000.0));
    assertEquals("1m", MetricRateFormatter.formatCompact(999_999.0));
    assertEquals("1.2m", MetricRateFormatter.formatCompact(1_200_000.0));
    assertEquals("1.4m", MetricRateFormatter.formatCompact(1_400_000.0));
    assertEquals("2.3m", MetricRateFormatter.formatCompact(2_300_000.0));
    assertEquals("1.5g", MetricRateFormatter.formatCompact(1_500_000_000.0));
    assertEquals("1.2t", MetricRateFormatter.formatCompact(1_200_000_000_000.0));
  }

  @Test
  void sanitizesInvalidNumbers() {
    assertEquals("0.00", MetricRateFormatter.formatCompact(Double.NaN));
    assertEquals("0.00", MetricRateFormatter.formatCompact(Double.POSITIVE_INFINITY));
    assertEquals("0.00", MetricRateFormatter.formatCompact(-5.0));
    assertEquals("0.00", MetricRateFormatter.formatDecimal(Double.NaN));
    assertEquals("0.00", MetricRateFormatter.formatDecimal(-1.0));
  }

  @Test
  void formatsDecimalAndExactRates() {
    assertEquals("17623.19", MetricRateFormatter.formatDecimal(17_623.19));
    assertEquals("0.00", MetricRateFormatter.formatDecimal(0.0));
    assertEquals("17,623.19", MetricRateFormatter.formatExact(17_623.19));
  }

  @Test
  void formatsDiskBytesHumanReadably() {
    assertEquals("-", MetricRateFormatter.formatBytes(-1L));
    assertEquals("0 B", MetricRateFormatter.formatBytes(0L));
    assertEquals("512 B", MetricRateFormatter.formatBytes(512L));
    assertEquals("1 KB", MetricRateFormatter.formatBytes(1024L));
    assertEquals("1.5 KB", MetricRateFormatter.formatBytes(1536L));
    assertEquals("256 KB", MetricRateFormatter.formatBytes(256L * 1024L));
    assertEquals("1.5 GB", MetricRateFormatter.formatBytes(1536L * 1024L * 1024L));
    assertEquals("2 TB", MetricRateFormatter.formatBytes(2L * 1024L * 1024L * 1024L * 1024L));
    assertEquals("1,024 B", MetricRateFormatter.formatExactBytes(1024L));
  }
}
