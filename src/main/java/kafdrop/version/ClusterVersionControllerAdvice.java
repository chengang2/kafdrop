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

import kafdrop.controller.BrokerController;
import kafdrop.controller.ClusterController;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ModelAttribute;

/**
 * Exposes {@code clusterVersion} to the Cluster Overview and Broker Detail views
 * without modifying Kafdrop's upstream controller classes.
 */
@ControllerAdvice(assignableTypes = {ClusterController.class, BrokerController.class})
public class ClusterVersionControllerAdvice {
  private final ClusterVersionService clusterVersionService;

  public ClusterVersionControllerAdvice(ClusterVersionService clusterVersionService) {
    this.clusterVersionService = clusterVersionService;
  }

  @ModelAttribute("clusterVersion")
  public ClusterVersionSnapshot clusterVersion() {
    return clusterVersionService.getClusterVersion();
  }
}
