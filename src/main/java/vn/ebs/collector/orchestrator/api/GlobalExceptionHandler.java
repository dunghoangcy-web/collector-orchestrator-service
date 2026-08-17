package vn.ebs.collector.orchestrator.api;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.dao.DataIntegrityViolationException;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorErrorCode;
import vn.ebs.collector.orchestrator.domain.error.OrchestratorException;
import vn.ebs.collector.orchestrator.infrastructure.observability.CorrelationIdFilter;

import java.time.Instant;
import java.util.List;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(OrchestratorException.class)
    public ResponseEntity<ErrorEnvelope> handleOrchestratorException(OrchestratorException e, HttpServletRequest request) {
        return ResponseEntity.status(statusFor(e.code()))
                .body(new ErrorEnvelope(e.code().name(), e.getMessage(), e.details(), correlationId(request), Instant.now()));
    }

    private HttpStatus statusFor(OrchestratorErrorCode code) {
        return switch (code) {
            case SOURCE_NOT_FOUND, JOB_NOT_FOUND, DEAD_LETTER_NOT_FOUND -> HttpStatus.NOT_FOUND;
            case NO_ACTIVE_SITE_PROFILE, IDEMPOTENCY_KEY_REUSED, INVALID_STATE_TRANSITION,
                 SOURCE_HAS_HISTORY, SOURCE_NOT_DISPATCHABLE, DEAD_LETTER_NOT_OPEN,
                 JOB_NOT_CANCELLABLE -> HttpStatus.CONFLICT;
            case PROFILE_CATALOG_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
            case ROUTE_NOT_IMPLEMENTED, VALIDATION_ERROR -> HttpStatus.UNPROCESSABLE_ENTITY;
        };
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ErrorEnvelope> handleValidation(MethodArgumentNotValidException e, HttpServletRequest request) {
        List<String> errors = e.getBindingResult().getFieldErrors().stream()
                .map(fieldError -> fieldError.getField() + ": " + fieldError.getDefaultMessage())
                .toList();
        return ResponseEntity.status(HttpStatus.UNPROCESSABLE_ENTITY)
                .body(new ErrorEnvelope("VALIDATION_ERROR", "Request không hợp lệ", errors,
                        correlationId(request), Instant.now()));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ErrorEnvelope> handleMalformedBody(HttpMessageNotReadableException e, HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(new ErrorEnvelope("MALFORMED_REQUEST", "Body request không đọc được hoặc có field lạ",
                        null, correlationId(request), Instant.now()));
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ErrorEnvelope> handleTypeMismatch(MethodArgumentTypeMismatchException e, HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(new ErrorEnvelope("INVALID_PARAMETER", "Tham số '" + e.getName() + "' không đúng kiểu",
                        null, correlationId(request), Instant.now()));
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    public ResponseEntity<ErrorEnvelope> handleMissingHeader(MissingRequestHeaderException e, HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST)
                .body(new ErrorEnvelope("MISSING_HEADER", e.getMessage(), null, correlationId(request), Instant.now()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ErrorEnvelope> handleIllegalArgument(IllegalArgumentException e, HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.UNPROCESSABLE_ENTITY)
                .body(new ErrorEnvelope("VALIDATION_ERROR", e.getMessage(), null, correlationId(request), Instant.now()));
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    public ResponseEntity<ErrorEnvelope> handleConflict(DataIntegrityViolationException e, HttpServletRequest request) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(new ErrorEnvelope("SOURCE_ACCESS_CONFLICT", "Dữ liệu Source Access xung đột hoặc đang được sử dụng",
                        null, correlationId(request), Instant.now()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorEnvelope> handleUnexpected(Exception e, HttpServletRequest request) {
        log.error("Lỗi không mong đợi khi xử lý request", e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(new ErrorEnvelope("INTERNAL_ERROR", "Đã xảy ra lỗi hệ thống", null,
                        correlationId(request), Instant.now()));
    }

    private String correlationId(HttpServletRequest request) {
        String value = request.getHeader(CorrelationIdFilter.HEADER);
        return value != null ? value : "unknown";
    }
}
