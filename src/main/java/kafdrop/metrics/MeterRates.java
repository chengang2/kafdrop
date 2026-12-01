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

/**
 * Immutable snapshot of Yammer Meter JMX rates (Mean, 1 min, 5 min, 15 min) for a single Kafka metric.
 */
public final class MeterRates {
  public static final MeterRates ZERO = new MeterRates(0.0, 0.0, 0.0, 0.0);

  private final double meanRate;
  private final double oneMinuteRate;
  private final double fiveMinuteRate;
  private final double fifteenMinuteRate;

  public MeterRates(double meanRate, double oneMinuteRate, double fiveMinuteRate, double fifteenMinuteRate) {
    this.meanRate = MetricRateFormatter.sanitize(meanRate);
    this.oneMinuteRate = MetricRateFormatter.sanitize(oneMinuteRate);
    this.fiveMinuteRate = MetricRateFormatter.sanitize(fiveMinuteRate);
    this.fifteenMinuteRate = MetricRateFormatter.sanitize(fifteenMinuteRate);
  }

  public double getMeanRate() {
    return meanRate;
  }

  public double getOneMinuteRate() {
    return oneMinuteRate;
  }

  public double getFiveMinuteRate() {
    return fiveMinuteRate;
  }

  public double getFifteenMinuteRate() {
    return fifteenMinuteRate;
  }

  public MeterRates plus(MeterRates other) {
    if (other == null || other == ZERO) {
      return this;
    }
    if (this == ZERO) {
      return other;
    }
    return new MeterRates(
      this.meanRate + other.meanRate,
      this.oneMinuteRate + other.oneMinuteRate,
      this.fiveMinuteRate + other.fiveMinuteRate,
      this.fifteenMinuteRate + other.fifteenMinuteRate
    );
  }

  public String getFormattedMeanRate() {
    return MetricRateFormatter.formatCompact(meanRate);
  }

  public String getFormattedOneMinuteRate() {
    return MetricRateFormatter.formatCompact(oneMinuteRate);
  }

  public String getFormattedFiveMinuteRate() {
    return MetricRateFormatter.formatCompact(fiveMinuteRate);
  }

  public String getFormattedFifteenMinuteRate() {
    return MetricRateFormatter.formatCompact(fifteenMinuteRate);
  }

  public String getFormattedOneMinuteDecimal() {
    return MetricRateFormatter.formatDecimal(oneMinuteRate);
  }

  public String getExactMeanRate() {
    return MetricRateFormatter.formatExact(meanRate);
  }

  public String getExactOneMinuteRate() {
    return MetricRateFormatter.formatExact(oneMinuteRate);
  }

  public String getExactFiveMinuteRate() {
    return MetricRateFormatter.formatExact(fiveMinuteRate);
  }

  public String getExactFifteenMinuteRate() {
    return MetricRateFormatter.formatExact(fifteenMinuteRate);
  }

  public String getTooltip() {
    return "Mean: " + getExactMeanRate() + "/s | 1m: " + getExactOneMinuteRate()
      + "/s | 5m: " + getExactFiveMinuteRate() + "/s | 15m: " + getExactFifteenMinuteRate() + "/s";
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof MeterRates that)) {
      return false;
    }
    return Double.compare(that.meanRate, meanRate) == 0
      && Double.compare(that.oneMinuteRate, oneMinuteRate) == 0
      && Double.compare(that.fiveMinuteRate, fiveMinuteRate) == 0
      && Double.compare(that.fifteenMinuteRate, fifteenMinuteRate) == 0;
  }

  @Override
  public int hashCode() {
    int result = Double.hashCode(meanRate);
    result = 31 * result + Double.hashCode(oneMinuteRate);
    result = 31 * result + Double.hashCode(fiveMinuteRate);
    result = 31 * result + Double.hashCode(fifteenMinuteRate);
    return result;
  }

  @Override
  public String toString() {
    return "MeterRates[mean=" + meanRate + ", 1m=" + oneMinuteRate
      + ", 5m=" + fiveMinuteRate + ", 15m=" + fifteenMinuteRate + "]";
  }
}
