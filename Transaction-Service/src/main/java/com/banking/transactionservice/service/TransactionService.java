package com.banking.transactionservice.service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.controller.TransactionController;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.entity.TransactionStatus;
import com.banking.transactionservice.entity.TransactionType;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.repo.TransactionRepo;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {
    private final TransactionRepo  transactionRepo;
    private final AccountServiceClient accountServiceClient;
    private final RedisTemplate<String, String> redisTemplate;

    private static final  String  TRANSACTION_INITIATED_TOPIC ="transaction.initiated";
    private static final  String  TRANSACTION_COMPLETED_TOPIC ="transaction.completed";
    private static final  String  TRANSACTION_REFUNDED_TOPIC ="transaction.refunded";
    private static final  String  FRAUD_DETECTED_TOPIC ="fraud.detected";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public TransactionResponse transfer(TransferRequest request){
        log.info(" saga start - Transfer {} -> {}  amount : {} "
        ,request.getSenderAccountNumber()
        ,request.getReceiverAccountNumber()
        ,request.getAmount());

        accountServiceClient.deductBalance(
                request.getSenderAccountNumber()
                ,request.getAmount());

        Transaction transaction=new Transaction();
        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setAmount(request.getAmount());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setDescription(request.getDescription());
        transaction.setReferenceNumber(UUID.randomUUID().toString());

        Transaction savedTransaction=transactionRepo.save(transaction);
        log.info(" transaction saved as processing {}", savedTransaction);

        TransactionInitiatedEvent event = new TransactionInitiatedEvent();
        event.setTransactionId(savedTransaction.getId());
        event.setSenderAccountNumber(transaction.getSenderAccountNumber());
        event.setReceiverAccountNumber(transaction.getReceiverAccountNumber());
        event.setAmount(transaction.getAmount());
        event.setDescription(request.getDescription());

        kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC,savedTransaction.getId(), event);
        log.info("saga step 2  transaction initiated event published {} ",savedTransaction.getId());

        return mapToResponse(savedTransaction);
    }
    public TransactionResponse getTransaction(String transactionId){
        return mapToResponse(transactionRepo.
                findById(transactionId).
                orElseThrow(()-> new RuntimeException("transaction not found" + transactionId)));
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber){
        return transactionRepo
                .findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    public TransactionResponse verifyOtp(String transactionId, String otp) {

        log.info(" verifyOtp for the Transaction : {} ", transactionId);

        Transaction transaction=transactionRepo.findById(transactionId)
                .orElseThrow(()-> new RuntimeException("transaction not found" + transactionId));

        String otpKey="Verification:otp"+ transactionId;
        String storedOtp=redisTemplate.opsForValue().get(otpKey);

        if(storedOtp==null){
            log.warn("OTP expired for the Transaction : {} ",transactionId);

            compensateTransaction(transaction,"OTP expired - Transaction cancelled and amount refunded");
            return mapToResponse(transaction);
        }

        if(!storedOtp.equals(otp)){
            log.warn("Wrong OTP blocking account and refunding : {} ",transactionId);
            redisTemplate.delete(otpKey);
            blockAccountAndCompensate(transaction,
                    "Wrong OTP entered - Transaction cancelled. " +
                    "Account blocked for Security purpose");
            return mapToResponse(transaction);
        }

        log.info("OTP Verified completing transaction : {} ",transactionId);
        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        return mapToResponse(transaction);
    }

    private void compensateTransaction(Transaction transaction, String reason) {
        log.info(" SAGA Compensating - refunding : {} amount : {}",
                transaction.getSenderAccountNumber(),
                transaction.getAmount());

        accountServiceClient.creditBalance(
                transaction.getSenderAccountNumber(),
                transaction.getAmount()
        );
        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason +
                " SAGA Compensation executed , amount refunded at "+ LocalDateTime.now());
        transactionRepo.save(transaction);

        Map<String, Object> refundEvent = new HashMap<>();
        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("reason", reason);

        String email = resolveEmail(transaction.getSenderAccountNumber());
        refundEvent.put("email", email);
        refundEvent.put("senderEmail", email);

        kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), refundEvent);

        log.info(" SAGA Compensation completed - {} refunded to {} ",
                transaction.getAmount(),transaction.getSenderAccountNumber());
    }

    private void blockAccountAndCompensate(Transaction transaction, String reason) {
        Map<String, Object> fraudEvent = new HashMap<>();
        fraudEvent.put("transactionId", transaction.getId());
        fraudEvent.put("accountNumber", transaction.getSenderAccountNumber());   // required by Account + Notification
        fraudEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        fraudEvent.put("reason", reason);
        fraudEvent.put("email", resolveEmail(transaction.getSenderAccountNumber()));

        kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), fraudEvent);
        log.warn("fraud.detected published - account : {}  will be blocked - kindly contact to the bank",
                transaction.getSenderAccountNumber());

        compensateTransaction(transaction,reason);
    }

    private void completeTransaction(Transaction transaction) {
        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepo.save(transaction);

        String senderEmail = resolveEmail(transaction.getSenderAccountNumber());
        String receiverEmail = resolveEmail(transaction.getReceiverAccountNumber());

        Map<String, Object> completedEvent = new HashMap<>();
        completedEvent.put("transactionId", transaction.getId());
        completedEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        completedEvent.put("receiverAccountNumber", transaction.getReceiverAccountNumber());
        completedEvent.put("amount", transaction.getAmount());
        completedEvent.put("description", transaction.getDescription());
        completedEvent.put("senderEmail", senderEmail);
        completedEvent.put("receiverEmail", receiverEmail);
        completedEvent.put("email", senderEmail);

        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), completedEvent);

        log.info("SAGA COMPLETE - Transaction: {} complete (senderEmail present={})",
                transaction.getId(), senderEmail != null);
    }



    private TransactionResponse mapToResponse(Transaction transaction){
        TransactionResponse transactionResponse=new TransactionResponse();
        transactionResponse.setId(transaction.getId());
        transactionResponse.setSenderAccountNumber(transaction.getSenderAccountNumber());
        transactionResponse.setReceiverAccountNumber(transaction.getReceiverAccountNumber());
        transactionResponse.setAmount(transaction.getAmount());
        transactionResponse.setStatus(transaction.getStatus());
        transactionResponse.setType(transaction.getType());
        transactionResponse.setDescription(transaction.getDescription());
        transactionResponse.setFailureReason(transaction.getFailureReason());
        transactionResponse.setReferenceNumber(transaction.getReferenceNumber());
        transactionResponse.setCreatedAt(transaction.getCreatedAt());
        transactionResponse.setCompletedAt(transaction.getCompletedAt());

        return transactionResponse;
    }

    public void processCleanResult(String transactionId) {

        Transaction transaction=transactionRepo.findById(transactionId)
                .orElseThrow(()-> new RuntimeException(
                        "Transaction not found with id: " + transactionId
                ));

        if(transaction.getStatus()!= TransactionStatus.PROCESSING){
            log.info("Your Transaction: {}  is not in processing state - skipping  ",transactionId);
            return;
        }

        completeTransaction(transaction);
    }

    /** Fetch account holder's email from Account-Service for Kafka payloads. */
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
