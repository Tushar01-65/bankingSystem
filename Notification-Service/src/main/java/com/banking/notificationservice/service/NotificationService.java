package com.banking.notificationservice.service;
import org.springframework.messaging.handler.annotation.Payload;
import jakarta.mail.MessagingException;
import jakarta.mail.internet.MimeMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.mail.MailException;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.util.Locale;
import java.util.Map;
import java.util.Set;

@Service
@Slf4j
public class NotificationService {

    private static final Set<String> EMAIL_KEYS = Set.of(
            "email", "recipientEmail", "userEmail", "customerEmail", "toEmail"
    );

    private final JavaMailSender mailSender;
    private final String mailFrom;
    private final boolean mailEnabled;

    @Autowired
    public NotificationService(
            @Autowired(required = false) JavaMailSender mailSender,
            @Value("${app.mail.from:}") String mailFrom,
            @Value("${app.mail.enabled:true}") boolean mailEnabled) {
        this.mailSender = mailSender;
        this.mailFrom = mailFrom;
        this.mailEnabled = mailEnabled;
    }

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeOtpGenerated(
            @Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String otp = (String) payload.get("otp");
            String transactionId = (String) payload.get("transactionId");
            String reason = (String) payload.get("reason");
            String amount = String.valueOf(payload.get("amount"));

            log.info("[KAFKA] topic=transaction.otp.generated account={} txnId={} amount={} otpMasked={}",
                    maskAccount(accountNumber), transactionId, amount, maskOtp(otp));

            sendAlert(accountNumber,
                    "TRANSACTION_VERIFICATION_REQUIRED",
                    String.format(
                            "Suspicious Activity detected on your account. %s " +
                                    "Reason: %s. " +
                                    "A Transaction of %s is pending verification. " +
                                    "Reference: %s. " +
                                    "Your OTP is %s. Valid for 5 minutes. " +
                                    "If this was not you - Ignore this message. ",
                            accountNumber, reason, amount, transactionId, otp
                    ),
                    extractEmail(payload),
                    "transaction.otp.generated",
                    transactionId);
        } catch (Exception e) {
            log.error("Error sending OTP notification: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(
            @Payload Map<String, Object> payload) {
        try {
            String senderAccountNumber = (String) payload.get("senderAccountNumber");
            String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
            String amount = String.valueOf(payload.get("amount"));
            String transactionId = String.valueOf(payload.getOrDefault("transactionId", "-"));

            log.info("[KAFKA] topic=transaction.completed txnId={} sender={} receiver={} amount={}",
                    transactionId, maskAccount(senderAccountNumber), maskAccount(receiverAccountNumber), amount);

            // debit alert
            sendAlert(senderAccountNumber,
                    "DEBIT ALERT",
                    String.format(
                            "%s amount debited from account %s  to  account %s",
                            amount,
                            senderAccountNumber,
                            receiverAccountNumber),
                    extractEmail(payload, "senderEmail", "email", "recipientEmail"),
                    "transaction.completed",
                    transactionId);
            // credited alert (fixed subject from DEBIT ALERT to CREDIT ALERT)
            sendAlert(receiverAccountNumber,
                    "CREDIT ALERT",
                    String.format(
                            "%s amount credited from account %s  to  account %s",
                            amount,
                            receiverAccountNumber,
                            senderAccountNumber),
                    extractEmail(payload, "receiverEmail"),
                    "transaction.completed",
                    transactionId);
        } catch (Exception e) {
            log.error("Error handling for transaction completed : {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(
            @Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");
            String transactionId = String.valueOf(payload.getOrDefault("transactionId", "-"));

            log.info("[KAFKA] topic=fraud.detected account={} txnId={} reason={}",
                    maskAccount(accountNumber), transactionId, reason);

            sendAlert(accountNumber,
                    "SUSPICIOUS ACTIVITY DETECTED",
                    String.format(
                            "Your account %s has been blocked" +
                                    "Reason %s" +
                                    "Please contact your bank immediately",
                            accountNumber, reason
                    ),
                    extractEmail(payload),
                    "fraud.detected",
                    transactionId);
        } catch (Exception e) {
            log.error("Error handling for fraud detected : {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "transaction.refunded")
    public void consumeTransactionRefunded(
            @Payload Map<String, Object> payload) {
        try {
            String senderAccount = (String) payload.get("senderAccountNumber");
            String amount = String.valueOf(payload.get("amount"));
            String reason = (String) payload.get("reason");
            String transactionId = String.valueOf(payload.getOrDefault("transactionId", "-"));

            log.info("[KAFKA] topic=transaction.refunded account={} txnId={} amount={} reason={}",
                    maskAccount(senderAccount), transactionId, amount, reason);

            sendAlert(senderAccount,
                    "TRANSACTION REFUNDED",
                    String.format(
                            "Your transaction of %s was cancelled." +
                                    "Reason %s." +
                                    "%s has been refunded on account %s",
                            amount, reason, amount, senderAccount
                    ),
                    extractEmail(payload, "senderEmail", "email", "recipientEmail"),
                    "transaction.refunded",
                    transactionId);
        } catch (Exception e) {
            log.error("Error sending refund notification : {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "payment.completed")
    public void consumePaymentCompleted(
            @Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String amount = String.valueOf(payload.get("amount"));
            Object razorpayPaymentId = payload.get("razorpayPaymentId");

            log.info("[KAFKA] topic=payment.completed account={} amount={} razorpayPaymentId={}",
                    maskAccount(accountNumber), amount, razorpayPaymentId);

            sendAlert(accountNumber,
                    "PAYMENT COMPLETED",
                    String.format(
                            "Payment of %s completed ." +
                                    "Razorpay ID: %s.",
                            amount, razorpayPaymentId
                    ),
                    extractEmail(payload),
                    "payment.completed",
                    String.valueOf(razorpayPaymentId));
        } catch (Exception e) {
            log.error("Error sending payment completed notification : {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "payment.failed")
    public void consumePaymentFailed(
            @Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            String amount = String.valueOf(payload.get("amount"));
            String paymentId = String.valueOf(payload.getOrDefault("paymentId", "-"));

            log.info("[KAFKA] topic=payment.failed account={} paymentId={} amount={}",
                    maskAccount(accountNumber), paymentId, amount);

            sendAlert(accountNumber,
                    "PAYMENT FAILED",
                    String.format(
                            "Your payment of %s could not processed." +
                                    "Please try again or contact support.",
                            amount
                    ),
                    extractEmail(payload),
                    "payment.failed",
                    paymentId);
        } catch (Exception e) {
            log.error("Error sending payment failed notification : {}", e.getMessage(), e);
        }
    }

    private void sendAlert(String accountNumber, String subject, String message) {
        log.info("--------------------------------------------------------");
        log.info("account: {}", accountNumber);
        log.info("subject: {}", subject);
        log.info("message: {}", message);
        log.info("--------------------------------------------------------");
    }

    private void sendAlert(
            String accountNumber,
            String subject,
            String message,
            String recipientEmail,
            String topic,
            String referenceId) {
        sendAlert(accountNumber, subject, message);

        if (!mailEnabled || mailSender == null) {
            log.info("[MAIL] skipped (mail disabled or JavaMailSender bean missing) topic={} ref={}", topic, referenceId);
            return;
        }

        if (recipientEmail == null || recipientEmail.isBlank()) {
            log.info("[MAIL] skipped (no email in payload for account={}) topic={} ref={}",
                    maskAccount(accountNumber), topic, referenceId);
            return;
        }

        String from = (mailFrom == null || mailFrom.isBlank()) ? "no-reply@banking.local" : mailFrom;
        sendEmailAsync(from, recipientEmail.trim(), subject, message, topic, referenceId, maskAccount(accountNumber));
    }

    @Async
    public void sendEmailAsync(
            String from,
            String to,
            String subject,
            String plainMessage,
            String topic,
            String referenceId,
            String maskedAccount) {
        try {
            MimeMessage mimeMessage = mailSender.createMimeMessage();
            MimeMessageHelper helper = new MimeMessageHelper(mimeMessage, true, "UTF-8");
            helper.setFrom(from);
            helper.setTo(to);
            helper.setSubject("Banking Alert: " + subject);
            String htmlBody = """
                    <h3>%s</h3>
                    <p><strong>Account:</strong> %s</p>
                    <p><strong>Topic:</strong> %s</p>
                    <p><strong>Reference:</strong> %s</p>
                    <p>%s</p>
                    """.formatted(subject, maskedAccount, topic, referenceId, plainMessage);
            helper.setText(htmlBody, true);

            mailSender.send(mimeMessage);
            log.info("[MAIL] sent to={} topic={} ref={} subject='{}'", maskEmail(to), topic, referenceId, subject);
        } catch (MessagingException | MailException e) {
            log.error("[MAIL] failed to={} topic={} ref={} error={}", maskEmail(to), topic, referenceId, e.getMessage(), e);
        }
    }

    private String extractEmail(Map<String, Object> payload, String... preferredKeys) {
        if (payload == null) {
            return null;
        }
        for (String key : preferredKeys) {
            Object value = payload.get(key);
            if (value instanceof String s && !s.isBlank() && s.contains("@")) {
                return s;
            }
        }
        for (String key : EMAIL_KEYS) {
            Object value = payload.get(key);
            if (value instanceof String s && !s.isBlank() && s.contains("@")) {
                return s;
            }
        }
        return null;
    }

    private String maskAccount(String accountNumber) {
        if (accountNumber == null || accountNumber.length() <= 4) {
            return "****";
        }
        return "****" + accountNumber.substring(accountNumber.length() - 4);
    }

    private String maskOtp(String otp) {
        if (otp == null || otp.isBlank()) {
            return "NONE";
        }
        return otp.length() <= 2 ? "**" : otp.charAt(0) + "****" + otp.charAt(otp.length() - 1);
    }

    private String maskEmail(String email) {
        int at = email.indexOf('@');
        if (at <= 1) {
            return "***" + email.substring(Math.max(at, 0));
        }
        return email.charAt(0) + "***" + email.substring(at).toLowerCase(Locale.ROOT);
    }
}