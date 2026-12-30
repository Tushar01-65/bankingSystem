package com.banking.transactionservice.client;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestParam;

import java.math.BigDecimal;
import java.util.Map;

@FeignClient(name = "Account-Service", url = "${account.service.url}")
public interface AccountServiceClient {

    @PutMapping("api/v1/accounts/{accountNumber}/deduct")
    public String deductBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount);

    @PutMapping("api/v1/accounts/{accountNumber}/credit")
    public String creditBalance(
            @PathVariable String accountNumber,
            @RequestParam BigDecimal amount);

    // NEW — used to attach email on Kafka events
    @GetMapping("api/v1/accounts/{accountNumber}")
    Map<String, Object> getAccount(@PathVariable String accountNumber);
}
