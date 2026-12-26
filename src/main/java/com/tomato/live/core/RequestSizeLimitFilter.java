package com.tomato.live.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.annotation.Order;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;

/**
 * Enforces a hard maximum request body size (default 1 MB) for all JSON/webhook write endpoints,
 * covering both Content-Length headers and chunked Transfer-Encoding streams.
 */
@Component
@Order(0)
public class RequestSizeLimitFilter extends OncePerRequestFilter {
    public static final long MAX_BODY_BYTES = 1_048_576L; // 1 MB

    private final ObjectMapper mapper;

    public RequestSizeLimitFilter(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws ServletException, IOException {
        String method = req.getMethod();
        if (!"POST".equalsIgnoreCase(method) && !"PUT".equalsIgnoreCase(method) && !"PATCH".equalsIgnoreCase(method)) {
            chain.doFilter(req, res);
            return;
        }
        long contentLength = req.getContentLengthLong();
        if (contentLength > MAX_BODY_BYTES) {
            writeTooLarge(res);
            return;
        }
        try {
            chain.doFilter(new LimitedBodyRequest(req, MAX_BODY_BYTES), res);
        } catch (RequestBodyTooLargeException e) {
            if (!res.isCommitted()) {
                writeTooLarge(res);
            }
        }
    }

    private void writeTooLarge(HttpServletResponse res) throws IOException {
        res.setStatus(HttpServletResponse.SC_REQUEST_ENTITY_TOO_LARGE);
        res.setContentType(MediaType.APPLICATION_JSON_VALUE);
        mapper.writeValue(res.getWriter(), ErrorResponse.of(
                "REQUEST_TOO_LARGE",
                "Request body exceeds maximum allowed size of " + MAX_BODY_BYTES + " bytes",
                Map.of("max_bytes", MAX_BODY_BYTES),
                UUID.randomUUID().toString()
        ));
    }

    static class RequestBodyTooLargeException extends RuntimeException {
        RequestBodyTooLargeException() {
            super("Request body exceeded maximum allowed bytes");
        }
    }

    private static class LimitedBodyRequest extends HttpServletRequestWrapper {
        private final long maxBytes;

        LimitedBodyRequest(HttpServletRequest request, long maxBytes) {
            super(request);
            this.maxBytes = maxBytes;
        }

        @Override
        public ServletInputStream getInputStream() throws IOException {
            ServletInputStream delegate = super.getInputStream();
            return new ServletInputStream() {
                private long bytesRead = 0L;

                private void track(int n) {
                    if (n > 0) {
                        bytesRead += n;
                        if (bytesRead > maxBytes) {
                            throw new RequestBodyTooLargeException();
                        }
                    }
                }

                @Override
                public int read() throws IOException {
                    int b = delegate.read();
                    if (b != -1) track(1);
                    return b;
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    int n = delegate.read(b, off, len);
                    track(n);
                    return n;
                }

                @Override
                public boolean isFinished() {
                    return delegate.isFinished();
                }

                @Override
                public boolean isReady() {
                    return delegate.isReady();
                }

                @Override
                public void setReadListener(ReadListener readListener) {
                    delegate.setReadListener(readListener);
                }
            };
        }
    }
}
