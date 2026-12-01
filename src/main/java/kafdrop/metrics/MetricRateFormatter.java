/*
 * Copyright 2026 Kafdrop contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafdrop.metrics;

import java.util.Locale;

/**
 * Formats JMX rate values consistently with CMAK-style display conventions:
 * <ul>
 *   <li>Compact rate (for Topic Detail Metrics &amp; byte rates): {@code 0.00}, {@code 12.34},
 *       {@code 1.6k}, {@code 3k}, {@code 799k}, {@code 1.4m}, {@code 2.3g}</li>
 *   <li>Decimal rate (for Topics table Producer Message/Sec): {@code 0.00}, {@code 17623.19}</li>
 * </ul>
 */
public final class MetricRateFormatter {
  private static final String[] SUFFIXES = {"", "k", "m", "g", "t"};

  private MetricRateFormatter() {
  }

  public static double sanitize(double value) {
    if (Double.isNaN(value) || Double.isInfinite(value) || value < 0.0) {
      return 0.0;
    }
    return value;
  }

  /**
   * Formats a per-second rate compactly (e.g. {@code 0.00}, {@code 1.6k}, {@code 3k}, {@code 799k}, {@code 1.4m}).
   */
  public static String formatCompact(double rawValue) {
    final double value = sanitize(rawValue);
    if (value < 1000.0) {
      // Avoid formatting 999.999 as "1000.00"
      if (value >= 999.995) {
        return "1k";
      }
      return String.format(Locale.US, "%.2f", value);
    }

    int unitIndex = 0;
    double scaled = value;
    while (scaled >= 1000.0 && unitIndex < SUFFIXES.length - 1) {
      scaled /= 1000.0;
      unitIndex++;
    }

    if (scaled >= 99.95) {
      final long rounded = Math.round(scaled);
      if (rounded >= 1000 && unitIndex < SUFFIXES.length - 1) {
        return "1" + SUFFIXES[unitIndex + 1];
      }
      return rounded + SUFFIXES[unitIndex];
    }

    final String oneDecimal = String.format(Locale.US, "%.1f", scaled);
    final String trimmed = oneDecimal.endsWith(".0")
      ? oneDecimal.substring(0, oneDecimal.length() - 2)
      : oneDecimal;
    return trimmed + SUFFIXES[unitIndex];
  }

  /**
   * Formats a per-second rate with two fixed decimal places (e.g. {@code 17623.19}, {@code 0.00}).
   */
  public static String formatDecimal(double rawValue) {
    return String.format(Locale.US, "%.2f", sanitize(rawValue));
  }

  /**
   * Formats a per-second rate with thousand separators and two decimal places for tooltips.
   */
  public static String formatExact(double rawValue) {
    return String.format(Locale.US, "%,.2f", sanitize(rawValue));
  }

  /**
   * Formats a disk byte count in human-readable binary units (e.g. {@code 0 B}, {@code 512 KB}, {@code 12.4 GB}).
   */
  public static String formatBytes(long bytes) {
    if (bytes < 0L) {
      return "-";
    }
    if (bytes < 1024L) {
      return bytes + " B";
    }
    final String[] units = {"B", "KB", "MB", "GB", "TB", "PB"};
    double value = bytes;
    int unitIndex = 0;
    while (value >= 1024.0 && unitIndex < units.length - 1) {
      value /= 1024.0;
      unitIndex++;
    }
    if (value >= 100.0) {
      return Math.round(value) + " " + units[unitIndex];
    }
    final String oneDecimal = String.format(Locale.US, "%.1f", value);
    final String trimmed = oneDecimal.endsWith(".0")
      ? oneDecimal.substring(0, oneDecimal.length() - 2)
      : oneDecimal;
    return trimmed + " " + units[unitIndex];
  }

  /**
   * Formats exact byte count with thousand separators for tooltips.
   */
  public static String formatExactBytes(long bytes) {
    if (bytes < 0L) {
      return "-";
    }
    return String.format(Locale.US, "%,d B", bytes);
  }
}
