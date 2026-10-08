package com.banking.accountservice.service;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AccountType;
import com.banking.accountservice.repo.AccountRepo;
import jakarta.transaction.Transactional;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.security.SecureRandom;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {

    private final AccountRepo accountRepo;
    private static SecureRandom random = new SecureRandom();
    public AccountResponse createAccount(@Valid CreateAccountRequest request) {
        log.info("creating account for : {}",request.getEmail());

        if(accountRepo.existsByEmail(request.getEmail())){
            throw new RuntimeException("account already exists");
        }
        Account account = new Account();
        account.setAccountHolderName(request.getAccountHolderName());
        account.setEmail(request.getEmail());
        account.setAccountType(request.getAccountType());
        account.setPhoneNumber(request.getPhoneNumber());
        account.setStatus(AccountStatus.ACTIVE);
        account.setBalance(request.getInitialDeposit());
        account.setAccountNumber(generateAccountNumber());
        account.setDailyTransactionLimit(
                request.getAccountType()== AccountType.SAVINGS
                ?new BigDecimal("100000")
                :new BigDecimal("500000")
        );
        Account saveAccount = accountRepo.save(account);
        log.info(
                "Account created successfully. Email: {}, Account Number: {}",
                saveAccount.getEmail(),
                saveAccount.getAccountNumber()
        );
        return mapToResponse(saveAccount);
    }

    public AccountResponse getAccount(String accountNumber) {
        Account account=accountRepo.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("account not found"));
        return mapToResponse(account);
    }

    public BigDecimal getBalance(String accountNumber) {
        Account account=accountRepo.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("account not found"));
        return account.getBalance();
    }

    public void blockAccount(String accountNumber) {
        log.info("blocking account : {}",accountNumber);
        Account account=accountRepo.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("account not found"));
        account.setStatus(AccountStatus.BLOCKED);
        accountRepo.save(account);
        log.info("account blocked :{}",accountNumber);
    }


    public void deductBalance(String accountNumber, BigDecimal amount) {
        log.info("deducting amount {} from account {} ",amount,accountNumber);
        Account account=accountRepo.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("account not found"));
        if(account.getStatus()!=AccountStatus.ACTIVE){
            throw new RuntimeException("account status not active");
        }
        if(account.getBalance().compareTo(amount)<0){
            throw new RuntimeException("balance not enough");
        }
        account.setBalance(account.getBalance().subtract(amount));
        accountRepo.save(account);
        log.info("balance updated. New balance -> {}",account.getBalance());
    }


    public void creditBalance(String accountNumber, BigDecimal amount) {
        log.info("crediting balance {} from account {} ",amount,accountNumber);
        Account account=accountRepo.findByAccountNumber(accountNumber)
                .orElseThrow(()->new RuntimeException("account not found"));

        if(account.getStatus()!=AccountStatus.ACTIVE)
            throw new RuntimeException("account status not active");

        account.setBalance(account.getBalance().add(amount));
        accountRepo.save(account);
        log.info("balance updated. New balance -> {}",account.getBalance());
    }

    private String generateAccountNumber() {
        String accountNumber;
        do {
            long i=random.nextLong(1_000_000_000_000L);
            accountNumber=String.format("%012d",i);
        }while (accountRepo.existsByAccountNumber(accountNumber));
        return accountNumber;
    }


    private AccountResponse mapToResponse(Account account) {
        AccountResponse accountResponse = new AccountResponse();
        accountResponse.setId(account.getId());
        accountResponse.setAccountHolderName(account.getAccountHolderName());
        accountResponse.setAccountNumber(account.getAccountNumber());
        accountResponse.setBalance(account.getBalance());
        accountResponse.setAccountType(account.getAccountType());
        accountResponse.setEmail(account.getEmail());
        accountResponse.setPhoneNumber(account.getPhoneNumber());
        accountResponse.setStatus(account.getStatus());
        accountResponse.setDailyTransactionLimit(account.getDailyTransactionLimit());
        accountResponse.setCreatedDate(account.getCreatedDate());

        return accountResponse;
    }

}
