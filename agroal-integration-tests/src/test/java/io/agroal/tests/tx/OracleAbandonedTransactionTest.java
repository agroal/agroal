package io.agroal.tests.tx;

import org.junit.jupiter.api.Tag;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.oracle.OracleContainer;

/**
 * Abandoned transaction integration test against Oracle Free using Testcontainers.
 */
@Tag( "testcontainers" )
@Testcontainers
class OracleAbandonedTransactionTest extends AbandonedTransactionTestBase {

    @Container
    static OracleContainer oracle = new OracleContainer( System.getProperty( "oracle.testcontainer.image", "gvenzl/oracle-free:slim-faststart" ) )
            .withUsername( "test" )
            .withPassword( "test" );

    @Override
    JdbcDatabaseContainer<OracleContainer> container() {
        return oracle;
    }

    @Override
    String createTableDDL() {
        return "CREATE TABLE ledger ( id NUMBER(10) PRIMARY KEY )";
    }
}
