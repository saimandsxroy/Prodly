package com.cloudforge.controlplane.api;

import com.cloudforge.controlplane.domain.IllegalStateTransitionException;
import com.cloudforge.controlplane.domain.ResourceNotFoundException;
import com.cloudforge.controlplane.domain.UnauthorizedException;
import com.cloudforge.fluxcore.dag.CyclicDagException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.Instant;
import java.util.List;

@RestControllerAdvice
public class GlobalExceptionHandler {

    public record ApiError(
            int status,
            String error,
            String message,
            Instant timestamp,
            List<String> details
    ) {
    }

    @ExceptionHandler(UnauthorizedException.class)
    public ResponseEntity<ApiError> handleUnauthorized(UnauthorizedException ex) {
        return build(HttpStatus.UNAUTHORIZED, "UNAUTHORIZED", ex.getMessage(), List.of());
    }

    @ExceptionHandler(ResourceNotFoundException.class)
    public ResponseEntity<ApiError> handleNotFound(ResourceNotFoundException ex) {
        return build(HttpStatus.NOT_FOUND, "NOT_FOUND", ex.getMessage(), List.of());
    }

    @ExceptionHandler(CyclicDagException.class)
    public ResponseEntity<ApiError> handleCyclicDag(CyclicDagException ex) {
        return build(HttpStatus.BAD_REQUEST, "CYCLIC_DAG", ex.getMessage(), ex.getCyclePath());
    }

    @ExceptionHandler(IllegalStateTransitionException.class)
    public ResponseEntity<ApiError> handleIllegalTransition(IllegalStateTransitionException ex) {
        return build(HttpStatus.CONFLICT, "ILLEGAL_STATE_TRANSITION", ex.getMessage(), List.of());
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    public ResponseEntity<ApiError> handleConflict(DataIntegrityViolationException ex) {
        return build(HttpStatus.CONFLICT, "DATA_CONFLICT", "Resource violates uniqueness or foreign key constraint", List.of());
    }

    @ExceptionHandler({IllegalArgumentException.class, MethodArgumentNotValidException.class})
    public ResponseEntity<ApiError> handleBadRequest(Exception ex) {
        return build(HttpStatus.BAD_REQUEST, "BAD_REQUEST", ex.getMessage(), List.of());
    }

    private static ResponseEntity<ApiError> build(
            HttpStatus status,
            String code,
            String message,
            List<String> details) {
        return ResponseEntity.status(status).body(new ApiError(
                status.value(),
                code,
                message,
                Instant.now(),
                details));
    }
}
