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

package kafdrop.consumers;

import jakarta.servlet.http.HttpServletRequest;
import kafdrop.controller.ConsumerController;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;

/**
 * Enriches Kafdrop's {@code /consumer/{groupId}} HTML detail view with live group state,
 * coordinator, active members, and per-partition owner host/client metadata without modifying
 * upstream {@link ConsumerController}.
 */
@ControllerAdvice(assignableTypes = ConsumerController.class)
public final class ConsumerDetailControllerAdvice {
  private final ConsumerGroupAdminSource adminSource;

  public ConsumerDetailControllerAdvice(ConsumerGroupAdminSource adminSource) {
    this.adminSource = adminSource;
  }

  @ModelAttribute("consumerDetail")
  public ConsumerGroupDetailVO consumerDetail(@PathVariable(value = "groupId", required = false) String groupId,
                                              HttpServletRequest request) {
    if (groupId == null || groupId.isBlank()) {
      return null;
    }
    final String accept = request != null ? request.getHeader("Accept") : null;
    if (accept != null && accept.contains(MediaType.APPLICATION_JSON_VALUE) && !accept.contains(MediaType.TEXT_HTML_VALUE)) {
      return null;
    }
    return adminSource.describeGroup(groupId);
  }
}
