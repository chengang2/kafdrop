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

package kafdrop.version;

import java.util.Map;

/**
 * Maps Apache Kafka KRaft {@code metadata.version} feature levels (from {@code MetadataVersion.java})
 * to human-readable release version strings.
 */
public final class KafkaMetadataVersionMapper {
  private static final Map<Short, String> FEATURE_LEVEL_TO_VERSION = Map.ofEntries(
    Map.entry((short) 1, "3.0-IV1"),
    Map.entry((short) 2, "3.1-IV0"),
    Map.entry((short) 3, "3.2-IV0"),
    Map.entry((short) 4, "3.3-IV0"),
    Map.entry((short) 5, "3.3-IV1"),
    Map.entry((short) 6, "3.3-IV2"),
    Map.entry((short) 7, "3.3-IV3"),
    Map.entry((short) 8, "3.4-IV0"),
    Map.entry((short) 9, "3.5-IV0"),
    Map.entry((short) 10, "3.5-IV1"),
    Map.entry((short) 11, "3.5-IV2"),
    Map.entry((short) 12, "3.6-IV0"),
    Map.entry((short) 13, "3.6-IV1"),
    Map.entry((short) 14, "3.6-IV2"),
    Map.entry((short) 15, "3.7-IV0"),
    Map.entry((short) 16, "3.7-IV1"),
    Map.entry((short) 17, "3.7-IV2"),
    Map.entry((short) 18, "3.7-IV3"),
    Map.entry((short) 19, "3.7-IV4"),
    Map.entry((short) 20, "3.8-IV0"),
    Map.entry((short) 21, "3.9-IV0"),
    Map.entry((short) 22, "4.0-IV0"),
    Map.entry((short) 23, "4.0-IV1"),
    Map.entry((short) 24, "4.0-IV2"),
    Map.entry((short) 25, "4.0-IV3"),
    Map.entry((short) 26, "4.1-IV0")
  );

  private KafkaMetadataVersionMapper() {
  }

  public static String toReleaseVersion(short featureLevel) {
    if (featureLevel <= 0) {
      return null;
    }
    return FEATURE_LEVEL_TO_VERSION.getOrDefault(featureLevel, "level " + featureLevel);
  }
}
