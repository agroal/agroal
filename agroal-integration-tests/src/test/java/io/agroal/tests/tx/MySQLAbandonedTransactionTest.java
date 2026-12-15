package io.agroal.tests.tx;

import org.junit.jupiter.api.Tag;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mysql.MySQLContainer;

/**
 * Abandoned transaction integration test against MySQL using Testcontainers.
 */
@Tag( "testcontainers" )
@Testcontainers
class MySQLAbandonedTransactionTest extends AbandonedTransactionTestBase {

    @Container
    static MySQLContainer mysql = new MySQLContainer( System.getProperty( "mysql.testcontainer.image", "mysql:8.0" ) );

    @Override
    JdbcDatabaseContainer<MySQLContainer> container() {
        return mysql;
    }

    @Override
    String createTableDDL() {
        return "CREATE TABLE ledger ( id INT PRIMARY KEY ) ENGINE=InnoDB";
    }
}
