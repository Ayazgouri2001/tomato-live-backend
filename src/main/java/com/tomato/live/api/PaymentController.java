package com.tomato.live.api;

import com.tomato.live.service.PaymentService;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/payments")
@Tag(name = "payments")
public class PaymentController {
    private final PaymentService paymentService;

    public PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @PostMapping("/webhook")
    public Map<String, Object> webhook(
            @RequestBody byte[] rawBody,
            @RequestHeader(value = "X-Signature", required = false) String signature
    ) {
        return paymentService.handleWebhook(rawBody, signature);
    }
}
