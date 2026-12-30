package com.banking.transactionservice.service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.repo.TransactionRepo;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {

    private final AccountServiceClient accountServiceClient;
    private final TransactionRepo transactionRepo;
    private final TransactionService transactionService;
    private final RedisTemplate<String, String> redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private static final long OTP_EXPIRY_MINUTES=5;
    private static final String TRANSACTION_OTP_GENERATED_TOPIC="transaction.otp.generated";

    @KafkaListener(topics = "verification.required")
    public void consumeVerificationRequired(
            @Payload Map<String , Object> payload){

        try {
            String transactionId = (String) payload.get("transactionId");
            String accountNumber = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");

            log.info("Verification Required  Transaction: {}  reason: {}",
                    transactionId, reason);

            Transaction transaction=transactionRepo.findById(transactionId)
                    .orElseThrow(()-> new RuntimeException(
                            "Transaction not found with id: " + transactionId
                    ));

            if(transaction.getStatus()!= TransactionStatus.PROCESSING){
                log.info("Your Transaction: {}  is not in processing state - skipping  ",transactionId);
                return;
            }


            String otp=String.format("%06d",(int) (Math.random()*900000)+100000);

            String otpKey="Verification:otp"+ transactionId;
            redisTemplate.opsForValue().set(otpKey,otp,OTP_EXPIRY_MINUTES, TimeUnit.MINUTES);


            transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
            transactionRepo.save(transaction);

            log.info("OTP generated for transaction: {}  expires in {} minutes",
                    transactionId, OTP_EXPIRY_MINUTES);

            String email = resolveEmail(accountNumber);

            Map<String, Object> otpEvent = new HashMap<>();
            otpEvent.put("transactionId", transactionId);
            otpEvent.put("accountNumber", accountNumber);
            otpEvent.put("reason", reason);
            otpEvent.put("otp", otp);
            otpEvent.put("amount", payload.get("amount"));
            otpEvent.put("email", email);
            otpEvent.put("recipientEmail", email);

            kafkaTemplate.send(TRANSACTION_OTP_GENERATED_TOPIC, transactionId, otpEvent);
            log.info("Published transaction.otp.generated emailPresent={}", email != null);
        }catch (Exception e){
            log.error("Error handling verification required: {}",e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.check.clean.result")
    public void consumeFraudCheckCleanResult(
            @Payload Map<String , Object> payload){
        try {
            String transactionId = (String) payload.get("transactionId");
            transactionService.processCleanResult(transactionId);
        } catch (Exception e) {
            log.error("error processing fraud check result : {} ",e.getMessage());
        }
    }

    private String resolveEmail(String accountNumber) {
        try {
            if (accountNumber == null || accountNumber.isBlank()) {
                return null;
            }
            Map<String, Object> account = accountServiceClient.getAccount(accountNumber);
            if (account != null && account.get("email") != null) {
                return account.get("email").toString();
            }
        } catch (Exception e) {
            log.warn("Could not resolve email for account {}: {}", accountNumber, e.getMessage());
        }
        return null;
    }
}
