package com.banking.notificationservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeOtpGenerated(
            @Payload Map<String , Object> payload){
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String otp = (String) payload.get("otp");
            String transactionId = (String) payload.get("transactionId");
            String reason = (String) payload.get("reason");
            String amount = String.valueOf(payload.get("amount"));

            sendAlert(accountNumber,
                    "TRANSACTION_VERIFICATION_REQUIRED",
                    String.format(
                            "Suspicious Activity detected on your account. %s " +
                                    "Reason: %s. " +
                                    "A Transaction of %s is pending verification. " +
                                    "Reference: %s. " +
                                    "Your OTP is %s. Valid for 5 minutes. " +
                                    "If this was not you - Ignore this message. ",
                            accountNumber,reason,amount,transactionId,otp
                    ));
        } catch (Exception e) {
            log.error("Error sending OTP notification: {}", e.getMessage());
        }

    }

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
            @Payload Map<String , Object> payload){
        try {
            String senderAccountNumber = (String) payload.get("senderAccountNumber");
            String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
            String amount = String.valueOf(payload.get("amount"));

            //  debit alert
            sendAlert(senderAccountNumber,
                    "DEBIT ALERT",
                    String.format(
                            "%s amount debited from account %s  to  account %s",
                            amount,
                            senderAccountNumber,
                            receiverAccountNumber)
            );
            //  credited alert
            sendAlert(receiverAccountNumber,
                    "DEBIT ALERT",
                    String.format(
                            "%s amount credited from account %s  to  account %s",
                            amount,
                            receiverAccountNumber,
                            senderAccountNumber)
            );
        }catch (Exception e){
            log.error("Error handling for transaction completed : {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(
            @Payload Map<String , Object> payload){
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");

            sendAlert(accountNumber,
                    "SUSPICIOUS ACTIVITY DETECTED",
                    String.format(
                            "Your account %s has been blocked" +
                                    "Reason %s" +
                                    "Please contact your bank immediately",
                            accountNumber,reason
                    ));
        }catch (Exception e){
            log.error("Error handling for fraud detected : {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransactionRefunded(
            @Payload Map<String , Object> payload){
        try {
            String senderAccount = (String) payload.get("senderAccountNumber");
            String amount = String.valueOf(payload.get("amount"));
            String reason= (String) payload.get("reason");
            sendAlert(senderAccount,
                    "TRANSACTION REFUNDED",
                    String.format(
                            "Your transaction of %s was cancelled." +
                                    "Reason %s." +
                                    "%s has been refunded on account %s",
                            amount,reason,amount,senderAccount
                    )
            );

        }catch (Exception e){
            log.error("Error sending refund notification : {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.completed")
    public void consumePaymentCompleted(
            @Payload Map<String , Object> payload){
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String amount = String.valueOf(payload.get("amount"));

            sendAlert(accountNumber,
                    "PAYMENT COMPLETED",
                    String.format(
                            "Payment of %s completed ." +
                                    "Razorpay ID: %s.",
                            amount,payload.get("razorpayPaymentId")
                    ));
        }catch (Exception e){
            log.error("Error sending payment completed notification : {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(
            @Payload Map<String , Object> payload){
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String amount = String.valueOf(payload.get("amount"));

            sendAlert(accountNumber,
                    "PAYMENT FAILED",
                    String.format(
                            "Your payment of %s could not processed." +
                                    "Please try again or contact support.",
                            amount
                    ));
        }catch (Exception e){
            log.error("Error sending payment failed notification : {}", e.getMessage());
        }
    }


    private void sendAlert(String accountNumber, String subject , String message){
        log.info("--------------------------------------------------------");
        log.info("account: {}", accountNumber);
        log.info("subject: {}", subject);
        log.info("message: {}",  message);
        log.info("--------------------------------------------------------");
    }
}