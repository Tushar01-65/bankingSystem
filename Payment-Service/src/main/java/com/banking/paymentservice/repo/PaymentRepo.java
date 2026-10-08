package com.banking.paymentservice.repo;

import com.banking.paymentservice.entity.Payment;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface PaymentRepo extends JpaRepository<Payment, String> {

    Optional<Payment> findByRazorpayOrderId(String orderId);
}
