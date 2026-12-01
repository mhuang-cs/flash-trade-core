package com.mhuang.hct.web;

import com.mhuang.hct.application.OrderTradeAppService;
import com.mhuang.hct.domain.exception.TradeExceptions.InsufficientStockException;
import com.mhuang.hct.domain.exception.TradeExceptions.OptimisticLockConflictException;
import com.mhuang.hct.domain.exception.TradeExceptions.TradeBizException;
import com.mhuang.hct.web.dto.OrderCreateRequest;
import com.mhuang.hct.web.dto.OrderCreateResponse;
import com.mhuang.hct.web.dto.PayCallbackRequest;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/orders")
public class OrderTradeController {

    private final OrderTradeAppService tradeAppService;

    public OrderTradeController(OrderTradeAppService tradeAppService) {
        this.tradeAppService = tradeAppService;
    }

    @PostMapping
    public ResponseEntity<OrderCreateResponse> createOrder(
            @Valid @RequestBody OrderCreateRequest request,
            @RequestHeader(value = "X-Trace-Id", required = false) String traceId) {
        String effectiveTrace = (traceId == null || traceId.isBlank()) ? UUID.randomUUID().toString() : traceId;
        return ResponseEntity.ok(tradeAppService.createOrder(request, effectiveTrace));
    }

    @PostMapping("/callbacks/payment")
    public ResponseEntity<Map<String, String>> paymentCallback(
            @Valid @RequestBody PayCallbackRequest request,
            @RequestHeader(value = "X-Trace-Id", required = false) String traceId) {
        String effectiveTrace = (traceId == null || traceId.isBlank()) ? UUID.randomUUID().toString() : traceId;
        boolean ack = tradeAppService.handlePaymentCallback(request, effectiveTrace);
        return ResponseEntity.ok(Map.of("ack", ack ? "SUCCESS" : "REJECTED"));
    }

    @ExceptionHandler(InsufficientStockException.class)
    public ResponseEntity<Map<String, Object>> handleInsufficientStock(InsufficientStockException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(Map.of("code", ex.getCode(), "message", ex.getMessage()));
    }

    @ExceptionHandler(OptimisticLockConflictException.class)
    public ResponseEntity<Map<String, Object>> handleLockConflict(OptimisticLockConflictException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT)
                .body(Map.of("code", ex.getCode(), "message", ex.getMessage()));
    }

    @ExceptionHandler(TradeBizException.class)
    public ResponseEntity<Map<String, Object>> handleBizError(TradeBizException ex) {
        return ResponseEntity.badRequest()
                .body(Map.of("code", ex.getCode(), "message", ex.getMessage()));
    }
}