package org.example;

import java.util.List;

public class Main {
    public static void main(String[] args) {
        DataGenerator dg = new DataGenerator();
        List<Long> accountIds = dg.generateAccountIds(100000);
        dg.exportTransactionsToCsv("transactions_data.csv", accountIds, 200000);
    }

}


