package com.tomato.live.api;

import com.tomato.live.core.ActorPrincipal;
import com.tomato.live.core.ApiException;
import com.tomato.live.core.AuthFilter;
import com.tomato.live.dto.ApiDtos.SupportAskRequest;
import com.tomato.live.dto.ApiDtos.SupportAskResponse;
import com.tomato.live.model.Role;
import com.tomato.live.service.SupportService;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/support")
@Tag(name = "support")
public class SupportController {
    private final SupportService supportService;

    public SupportController(SupportService supportService) {
        this.supportService = supportService;
    }

    @PostMapping("/ask")
    public SupportAskResponse ask(@Valid @RequestBody SupportAskRequest req, HttpServletRequest httpReq) {
        return supportService.ask(req.orderId(), req.question(), AuthFilter.requirePrincipal(httpReq));
    }

    /** Global delay summary across all orders — strictly ADMIN only. */
    @GetMapping("/ops/delays")
    public Map<String, Object> opsDelays(HttpServletRequest httpReq) {
        ActorPrincipal principal = AuthFilter.requirePrincipal(httpReq);
        if (principal.role() != Role.ADMIN) {
            throw new ApiException("FORBIDDEN", "Only admin can access global ops delay summary", HttpStatus.FORBIDDEN);
        }
        return supportService.opsDelaySummary();
    }
}
