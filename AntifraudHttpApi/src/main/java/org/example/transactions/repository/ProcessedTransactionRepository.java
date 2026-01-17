package org.example.transactions.repository;

import org.example.transactions.entity.ProcessedTransaction;
//import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.jdbc.core.BeanPropertyRowMapper;
import org.springframework.jdbc.core.JdbcTemplate;
//import org.springframework.stereotype.Repository;
import org.springframework.stereotype.Repository;
import org.springframework.stereotype.Service;

import java.util.List;

//@Repository
//public interface ProcessedTransactionRepository extends JpaRepository<ProcessedTransaction, Long> {
//    // Метод для поиска транзакций по transaction_id и account_id
//    List<ProcessedTransaction> findByTransactionIdAndAccountId(String transactionId, Long accountId);
//}
@Repository
public class ProcessedTransactionRepository {
    private final JdbcTemplate jdbcTemplate;

    public ProcessedTransactionRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public List<ProcessedTransaction> findByTransactionIdAndAccountId(String transactionId, Long accountId) {
        String sql = "SELECT * FROM dm_transaction_online WHERE transaction_id = ? AND account_id = ?";
        return jdbcTemplate.query(sql, new BeanPropertyRowMapper<>(ProcessedTransaction.class), transactionId, accountId);
    }
}



