package io.agroal.tests.tx;

import org.junit.jupiter.api.Tag;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mssqlserver.MSSQLServerContainer;

/**
 * Abandoned transaction integration test against MSSQL using Testcontainers.
 */
@Tag( "testcontainers" )
@Testcontainers
class MSSQLAbandonedTransactionTest extends AbandonedTransactionTestBase {

    @Container
    static MSSQLServerContainer mssql = new MSSQLServerContainer( System.getProperty( "mssql.testcontainer.image", "mcr.microsoft.com/mssql/server:2022-CU23-ubuntu-22.04" ) )
            .acceptLicense();

    @Override
    JdbcDatabaseContainer<MSSQLServerContainer> container() {
        return mssql;
    }

    @Override
    String dropTableDDL() {
        return "IF OBJECT_ID('ledger', 'U') IS NOT NULL DROP TABLE ledger";
    }
}
