package io.agroal.tests.tx;

import org.junit.jupiter.api.Tag;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mariadb.MariaDBContainer;

/**
 * Abandoned transaction integration test against MariaDB using Testcontainers.
 */
@Tag( "testcontainers" )
@Testcontainers
class MariaDBAbandonedTransactionTest extends AbandonedTransactionTestBase {

    @Container
    static MariaDBContainer mariadb = new MariaDBContainer( System.getProperty( "mariadb.testcontainer.image", "mariadb:11" ) );

    @Override
    JdbcDatabaseContainer<MariaDBContainer> container() {
        return mariadb;
    }

    @Override
    String createTableDDL() {
        return "CREATE TABLE ledger ( id INT PRIMARY KEY ) ENGINE=InnoDB";
    }
}
