package io.fleetsentinel.api.live.web;

import io.fleetsentinel.api.live.model.LiveFailure;
import io.fleetsentinel.api.live.signaling.ExchangeController;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.reflect.Type;
import java.net.URI;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.core.MethodParameter;
import org.springframework.http.*;
import org.springframework.http.converter.HttpMessageConverter;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;
import org.springframework.web.servlet.mvc.method.annotation.RequestBodyAdviceAdapter;

/** The demo control endpoints assume a local operator. Do not let arbitrary sites start a stream. */
@ControllerAdvice(assignableTypes = {LiveController.class, ExchangeController.class})
@ConditionalOnProperty(name = "fleetsentinel.live.enabled", havingValue = "true")
public final class LiveRequestPolicy extends RequestBodyAdviceAdapter implements WebMvcConfigurer, HandlerInterceptor {
    private static final int MAX_BYTES = 49152;

    @ExceptionHandler(LiveFailure.class)
    ResponseEntity<Void> failure(LiveFailure failure) {
        HttpStatus status = switch (failure.getReason()) {
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
            case VIEW_ENDED -> HttpStatus.GONE;
            case EXCHANGE_BUSY -> HttpStatus.TOO_MANY_REQUESTS;
            case EXCHANGE_CONFLICT -> HttpStatus.CONFLICT;
        };
        return ResponseEntity.status(status).build();
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<Void> invalidSignal() {
        return ResponseEntity.badRequest().build();
    }

    @Override public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(this).addPathPatterns("/api/live/**", "/api/fleet", "/internal/live/**", "/offers", "/answers");
    }

    @Override public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler) {
        response.setHeader("Cache-Control", "no-store");
        String origin = request.getHeader("Origin");
        if (origin == null) return true;
        try {
            URI uri = URI.create(origin);
            String host = uri.getHost();
            if (("http".equals(uri.getScheme()) || "https".equals(uri.getScheme()))
                    && ("localhost".equals(host) || "127.0.0.1".equals(host) || "[::1]".equals(host))) return true;
        } catch (IllegalArgumentException malformed) {
            // Invalid origins are denied too.
        }
        throw new ResponseStatusException(HttpStatus.FORBIDDEN);
    }

    @Override public boolean supports(MethodParameter parameter, Type type, Class<? extends HttpMessageConverter<?>> converter) {
        return true;
    }

    @Override public HttpInputMessage beforeBodyRead(HttpInputMessage input, MethodParameter parameter, Type type,
                                                    Class<? extends HttpMessageConverter<?>> converter) throws IOException {
        byte[] body = input.getBody().readNBytes(MAX_BYTES + 1);
        if (body.length > MAX_BYTES) throw new ResponseStatusException(HttpStatus.CONTENT_TOO_LARGE);
        return new HttpInputMessage() {
            @Override public HttpHeaders getHeaders() { return input.getHeaders(); }
            @Override public ByteArrayInputStream getBody() { return new ByteArrayInputStream(body); }
        };
    }
}
