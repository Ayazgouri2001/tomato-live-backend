package com.tomato.live.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tomato.live.config.AppProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

@Component
@Order(2)
public class AuthFilter extends OncePerRequestFilter {
    public static final String PRINCIPAL_ATTR = "actorPrincipal";
    private final JwtService jwtService;
    private final ObjectMapper mapper;
    private final AppProperties props;

    public AuthFilter(JwtService jwtService, ObjectMapper mapper, AppProperties props) {
        this.jwtService = jwtService;
        this.mapper = mapper;
        this.props = props;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        String requestId = req.getHeader("X-Request-Id");
        if (requestId == null || requestId.isBlank()) {
            requestId = UUID.randomUUID().toString();
        }
        req.setAttribute("requestId", requestId);
        res.setHeader("X-Request-Id", requestId);

        String path = req.getRequestURI();
        // Critical fix #1: /api/eval/actors is ONLY reachable when explicitly enabled by env flag
        if (path.equals("/api/eval/actors") && !props.isEnableEvalHooks()) {
            writeError(res, HttpServletResponse.SC_NOT_FOUND, "EVAL_HOOKS_DISABLED",
                    "Eval hooks are disabled on this deployment", requestId);
            return;
        }

        if (isPublicPath(path)) {
            chain.doFilter(req, res);
            return;
        }

        String token = extractToken(req);
        if (token == null || token.isBlank()) {
            writeError(res, HttpServletResponse.SC_UNAUTHORIZED, "UNAUTHORIZED",
                    "Authorization Bearer token is required", requestId);
            return;
        }

        try {
            ActorPrincipal principal = jwtService.verifyToken(token);
            req.setAttribute(PRINCIPAL_ATTR, principal);
            chain.doFilter(req, res);
        } catch (ApiException ex) {
            writeError(res, HttpServletResponse.SC_UNAUTHORIZED, ex.getCode(), ex.getMessage(), requestId);
        }
    }

    private boolean isPublicPath(String path) {
        return path.equals("/")
                || path.equals("/index.html")
                || path.equals("/health")
                || path.equals("/actuator/health")
                || path.equals("/actuator/info")
                || path.equals("/api/auth/login")
                || path.equals("/api/auth/register")
                || (path.equals("/api/eval/actors") && props.isEnableEvalHooks())
                || path.equals("/api/payments/webhook")
                || path.startsWith("/docs")
                || path.startsWith("/swagger-ui")
                || path.startsWith("/openapi.json")
                || path.startsWith("/v3/api-docs")
                || path.startsWith("/assets/")
                || path.equals("/favicon.ico");
    }

    private String extractToken(HttpServletRequest req) {
        String auth = req.getHeader("Authorization");
        if (auth != null && auth.toLowerCase().startsWith("bearer ")) {
            return auth.substring(7).trim();
        }
        // Security hardening: SSE ?token= query parameter is disabled by default to avoid URL/log leaks
        if (props.isAllowSseQueryToken() && req.getRequestURI().endsWith("/track")) {
            String qToken = req.getParameter("token");
            if (qToken != null && !qToken.isBlank()) {
                return qToken.trim();
            }
        }
        return null;
    }

    private void writeError(HttpServletResponse res, int status, String code, String msg, String reqId)
            throws IOException {
        res.setStatus(status);
        res.setContentType(MediaType.APPLICATION_JSON_VALUE);
        mapper.writeValue(res.getWriter(), ErrorResponse.of(code, msg, null, reqId));
    }

    public static ActorPrincipal requirePrincipal(HttpServletRequest req) {
        Object p = req.getAttribute(PRINCIPAL_ATTR);
        if (p instanceof ActorPrincipal ap) {
            return ap;
        }
        throw new ApiException("UNAUTHORIZED", "Authentication required", org.springframework.http.HttpStatus.UNAUTHORIZED);
    }
}
