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

package kafdrop.kraft;

/**
 * Abstraction for probing Kafka KRaft metadata quorum state.
 */
public interface KRaftQuorumAdminSource {
  ProbeResult describeQuorum();

  enum Status {
    AVAILABLE,
    UNSUPPORTED,
    TRANSIENT_FAILURE
  }

  record ProbeResult(Status status, KRaftQuorumSnapshot snapshot, String detail) {
    public static ProbeResult available(KRaftQuorumSnapshot snapshot) {
      return new ProbeResult(Status.AVAILABLE, snapshot, null);
    }

    public static ProbeResult unsupported(String detail) {
      return new ProbeResult(Status.UNSUPPORTED, KRaftQuorumSnapshot.unavailable(), detail);
    }

    public static ProbeResult transientFailure(String detail) {
      return new ProbeResult(Status.TRANSIENT_FAILURE, KRaftQuorumSnapshot.unavailable(), detail);
    }
  }
}
