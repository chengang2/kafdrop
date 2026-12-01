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

import java.io.IOException;
import java.io.Serializable;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.rmi.server.RMIClientSocketFactory;

/**
 * {@link RMIClientSocketFactory} that enforces explicit TCP connect and socket read timeouts
 * so unreachable or firewalled JMX endpoints cannot stall polling threads.
 */
final class TimeoutRmiClientSocketFactory implements RMIClientSocketFactory, Serializable {
  private static final long serialVersionUID = 1L;

  private final int connectTimeoutMs;
  private final int readTimeoutMs;

  TimeoutRmiClientSocketFactory(int connectTimeoutMs, int readTimeoutMs) {
    this.connectTimeoutMs = connectTimeoutMs;
    this.readTimeoutMs = readTimeoutMs;
  }

  @Override
  public Socket createSocket(String host, int port) throws IOException {
    final var socket = new Socket();
    socket.setSoTimeout(readTimeoutMs);
    socket.connect(new InetSocketAddress(host, port), connectTimeoutMs);
    return socket;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TimeoutRmiClientSocketFactory that)) {
      return false;
    }
    return connectTimeoutMs == that.connectTimeoutMs && readTimeoutMs == that.readTimeoutMs;
  }

  @Override
  public int hashCode() {
    return 31 * connectTimeoutMs + readTimeoutMs;
  }
}
