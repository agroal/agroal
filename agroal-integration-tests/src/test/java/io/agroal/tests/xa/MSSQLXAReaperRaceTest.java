package io.agroal.tests.xa;

import java.util.logging.Logger;

import org.jboss.byteman.contrib.bmunit.BMUnitConfig;
import org.junit.jupiter.api.Tag;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mssqlserver.MSSQLServerContainer;

/**
 * XA reaper race integration test against MSSQL using Testcontainers.
 * Uses WAITFOR DELAY for slow SQL that holds the read lock past the transaction timeout.
 *
 * MSSQL XA requires the JDBC XA stored procedures to be installed.
 * The init script (mssql-xa-init.sql) installs them via sp_sqljdbc_xa_install.
 */
@Tag( "testcontainers" )
@Testcontainers
@BMUnitConfig(debug = true)
class MSSQLXAReaperRaceTest extends XAReaperRaceTestBase {

    private static final Logger logger = Logger.getLogger( MSSQLXAReaperRaceTest.class.getName() );

    @Container
    static MSSQLServerContainer mssql = new MSSQLServerContainer( System.getProperty( "mssql.testcontainer.image", "mcr.microsoft.com/mssql/server:2022-CU23-ubuntu-22.04" ) )
            .acceptLicense()
            .withInitScript( "mssql-xa-init.sql" );

    @Override
    String xaDataSourceClassName() {
        return "com.microsoft.sqlserver.jdbc.SQLServerXADataSource";
    }

    @Override
    JdbcDatabaseContainer<MSSQLServerContainer> container() {
        return mssql;
    }

    @Override
    String slowSQL() {
        return "WAITFOR DELAY '00:00:04'";
    }

    /**
     * MSSQL's MSDTC actively cancels the distributed transaction when the
     * reaper fires, causing the in-flight WAITFOR DELAY to throw:
     * "The Microsoft Distributed Transaction Coordinator (MS DTC) has cancelled the distributed transaction."
     *
     * This differs from PostgreSQL/MySQL/MariaDB where the XAConnectionLock
     * read lock blocks end(TMFAIL) and the slow SQL completes normally.
     */
    @Override
    boolean slowSQLThrowsOnReaperTimeout() {
        return true;
    }

    /**
     * AG-332 - MSDTC cancels and then forgets the distributed transaction as soon as end(TMFAIL)
     * disassociates the branch. When the reaper's delayed rollback() reaches the server after
     * that, the driver answers XAER_NOTA: the branch is already rolled back. Whether MSDTC gets
     * there first depends on how much wall clock passes between the two calls, so the outcome is
     * machine dependent and must not fail the test.
     */
    @Override
    boolean rollbackMayReportNoSuchTransaction() {
        return true;
    }

    @Override
    String createTableDDL() {
        return "IF OBJECT_ID('xa_reaper_test', 'U') IS NULL " +
               "CREATE TABLE xa_reaper_test ( id INT PRIMARY KEY, val VARCHAR(100) )";
    }

    @Override
    String truncateTableSQL() {
        return "IF OBJECT_ID('xa_reaper_test', 'U') IS NOT NULL DELETE FROM xa_reaper_test";
    }

   
}
