package com.banking.transactionservice.repo;

import com.banking.transactionservice.entity.Transaction;
import org.hibernate.internal.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface TransactionRepo extends JpaRepository<Transaction, String> {

    @Query("SELECT t FROM Transaction t WHERE t.senderAccountNumber = :accountNumber " +
            "OR t.receiverAccountNumber = :accountNumber ORDER BY t.createdAt DESC")
    List<Transaction> findBySenderAccountNumberOrderByCreatedAtDesc(
            @Param("accountNumber") String accountNumber);
}
