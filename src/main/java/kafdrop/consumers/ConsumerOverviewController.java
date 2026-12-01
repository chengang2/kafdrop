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

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;

/**
 * Serves the cluster-wide Consumers overview HTML page and JSON API.
 */
@Tag(name = "consumer-overview-controller", description = "Cluster Consumers Overview Controller")
@Controller
@RequestMapping("/consumers")
public final class ConsumerOverviewController {
  private final ConsumerOverviewService overviewService;

  public ConsumerOverviewController(ConsumerOverviewService overviewService) {
    this.overviewService = overviewService;
  }

  @GetMapping
  public String consumersOverview(@RequestParam(value = "filter", required = false) String filter,
                                  @RequestParam(value = "refresh", defaultValue = "false") boolean refresh,
                                  Model model) {
    final var snapshot = overviewService.getSnapshot(refresh);
    model.addAttribute("consumerSnapshot", snapshot);
    model.addAttribute("consumers", snapshot.getConsumers());
    if (filter != null) {
      model.addAttribute("filter", filter);
    }
    return "consumer-overview";
  }

  @Operation(summary = "getAllConsumers", description = "Get cluster-wide consumer groups with topic coverage and lag")
  @ApiResponses(value = {@ApiResponse(responseCode = "200", description = "Success")})
  @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
  public @ResponseBody ConsumerOverviewSnapshot getAllConsumers(
    @RequestParam(value = "refresh", defaultValue = "false") boolean refresh) {
    return overviewService.getSnapshot(refresh);
  }
}
