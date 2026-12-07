package io.agroal.tests.tx;

import org.junit.jupiter.api.Tag;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Abandoned transaction integration test against PostgreSQL using Testcontainers.
 */
@Tag( "testcontainers" )
@Testcontainers
class PostgreSQLAbandonedTransactionTest extends AbandonedTransactionTestBase {

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer( System.getProperty( "postgres.testcontainer.image", "postgres:17-alpine" ) );

    @Override
    JdbcDatabaseContainer<PostgreSQLContainer> container() {
        return postgres;
    }
}
