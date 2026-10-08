package com.banking.paymentservice.service;

import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.entity.PaymentStatus;
import com.banking.paymentservice.repo.PaymentRepo;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;
import com.razorpay.Utils;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {

    @Value("${razorpay.key-id}")
    private String keyId;

    @Value("${razorpay.key-secret}")
    private String keySecret;

    @Value("${razorpay.webhook-secret}")
    private String webhookSecret;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final PaymentRepo paymentRepo;
    private final KafkaTemplate<String,Object> kafkaTemplate;

    private static String PAYMENT_COMPLETED_TOPIC="payment.completed";
    private static String PAYMENT_FAILED_TOPIC="payment.failed";


    public PaymentResponse createPaymentOrder(@Valid CreatePaymentRequest request) throws RazorpayException {
        log.info("creating payment order for account {} : amount {} ",
                request.getAccountNumber(), request.getAmount());


        RazorpayClient razorpayClient=new RazorpayClient(keyId,keySecret);

        int convertedAmount=request.getAmount().
                multiply(BigDecimal.valueOf(100)).
                intValue();

        JSONObject orderRequest=new JSONObject();
        orderRequest.put("amount",convertedAmount);
        orderRequest.put("currency","INR");
        orderRequest.put("receipt","rcpt_"+ System.currentTimeMillis()+ UUID.randomUUID().toString()
                .replace("-","").substring(0,10));


        Order razorpayOrder=razorpayClient.orders.create(orderRequest);

        log.info("razorpayOrder  created : {}",razorpayOrder.get("id").toString());

        Payment payment=new Payment();
        payment.setRazorpayOrderId(razorpayOrder.get("id").toString());
        payment.setAccountNumber(request.getAccountNumber());
        payment.setAmount(request.getAmount());
        payment.setCurrency("INR");
        payment.setStatus(PaymentStatus.CREATED);
        payment.setDescription(request.getDescription());

        Payment savedPayment=paymentRepo.save(payment);

        return new PaymentResponse(
                savedPayment.getId(),
                razorpayOrder.get("id").toString(),
                savedPayment.getAmount(),
                "INR",
                "CREATED",
                keyId
        );
    }



    public void handleWebhook(String rawPayload, String signature) {
        boolean isValid;
        try {
            isValid = Utils.verifyWebhookSignature(rawPayload, signature, webhookSecret);
        } catch (RazorpayException e) {
            log.error("Webhook signature verification failed: {}", e.getMessage());
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Could not verify Razorpay webhook signature");
        }

        if (!isValid) {
            log.warn("Invalid Razorpay webhook signature — rejecting request");
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid Razorpay webhook signature");
        }

        Map<String, Object> payload;
        try {
            payload = objectMapper.readValue(rawPayload, Map.class);
        } catch (JacksonException e) {
            log.error("Failed to parse webhook payload: {}", e.getMessage());
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Malformed webhook payload");
        }

        String event = (String) payload.get("event");
        if ("payment.captured".equals(event)) {
            handlePaymentSuccess(payload);
        } else if ("payment.failed".equals(event)) {
            handlePaymentFailure(payload);
        } else {
            log.info("Ignoring unhandled Razorpay event type: {}", event);
        }
    }

    private void handlePaymentFailure(Map<String, Object> payload) {
        try {
            Map<String, Object> paymentData=extractPaymentData(payload);
            String orderId=(String) paymentData.get("orderId");

            Payment payment=paymentRepo.findByRazorpayOrderId(orderId)
                    .orElseThrow(()-> new RuntimeException(
                            "Payment not found for order :"+ orderId
                    ));
            payment.setStatus(PaymentStatus.FAILED);
            payment.setFailureReason("payment failed via Razorpay");
            paymentRepo.save(payment);

            Map<String,Object> event=new HashMap<>();
            event.put("paymentId",payment.getId());
            event.put("accountNumber",payment.getAccountNumber());
            event.put("amount",payment.getAmount());
            event.put("Reason","payment failed via Razorpay");

            kafkaTemplate.send(PAYMENT_FAILED_TOPIC,payment.getId(),event);
            log.warn("Payment failed : {}",payment.getId());


        }catch (Exception e){
            log.error("Error handling payment failure : {}",e.getMessage());
        }
    }

    private void handlePaymentSuccess(Map<String, Object> payload) {
        try {
            Map<String, Object> paymentData=extractPaymentData(payload);
            String orderId=(String) paymentData.get("orderId");
            String paymentId=(String) paymentData.get("paymentId");

            Payment payment=paymentRepo.findByRazorpayOrderId(orderId)
                    .orElseThrow(()-> new RuntimeException(
                            "Payment not found for order :"+ orderId
                    ));

            payment.setRazorpayPaymentId(paymentId);
            payment.setStatus(PaymentStatus.COMPLETED);
            paymentRepo.save(payment);


            Map<String,Object> event=new HashMap<>();
            event.put("paymentId",payment.getId());
            event.put("accountNumber",payment.getAccountNumber());
            event.put("amount",payment.getAmount());
            event.put("razorpayPaymentId",paymentId);

            kafkaTemplate.send(PAYMENT_COMPLETED_TOPIC,payment.getId(),event);
            log.info("Payment completed successfully : {}",payment.getId());
        }catch (Exception e){
            log.error("Error handling payment success : {} ",e.getMessage());
        }
    }

    private Map<String, Object> extractPaymentData(Map<String, Object> payload) {

        Map<String,Object> entity=(Map<String, Object>) payload.get("payload");
        Map<String,Object> paymentWrapper=(Map<String, Object>) entity.get("payment");
        return (Map<String, Object>) paymentWrapper.get("entity");
    }
}
