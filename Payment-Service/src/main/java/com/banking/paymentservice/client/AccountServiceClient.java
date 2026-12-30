package com.banking.paymentservice.client;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;

import java.util.Map;

@FeignClient(name = "Account-Service", url = "${account.service.url}")
public interface AccountServiceClient {

    /**
     * GET /api/v1/accounts/{accountNumber}
     * Response includes: email, accountNumber, accountHolderName, ...
     */
    @GetMapping("api/v1/accounts/{accountNumber}")
    Map<String, Object> getAccount(@PathVariable String accountNumber);
}
