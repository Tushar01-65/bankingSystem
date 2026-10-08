package com.banking.paymentservice.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CreatePaymentRequest {
    @NotBlank(message = "account is required ")
    private String accountNumber;

    @NotNull(message = "without amount we cannot perform further operation")
    @Positive(message = "amount must be positive")
    private BigDecimal amount;

    private String description;

}
