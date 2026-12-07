// Copyright (C) 2017 Red Hat, Inc. and individual contributors as indicated by the @author tags.
// You may not use this file except in compliance with the Apache License, Version 2.0.

package io.agroal.test.basic;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.test.MockConnection;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

import static io.agroal.test.AgroalTestGroup.FUNCTIONAL;
import static io.agroal.test.MockDriver.deregisterMockDriver;
import static io.agroal.test.MockDriver.registerMockDriver;
import static java.util.logging.Logger.getLogger;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * AG-333 - A transaction the application left open when it returned the connection has to be discarded.
 * <p>
 * Reproducer for https://github.com/agroal/agroal/issues/238 (previously reported as AG-246). Without the rollback,
 * the work of a unit that never reached {@code commit()} ends up permanently in the database: on a pool configured
 * with auto-commit on, the auto-commit restore in {@code ConnectionHandler.resetConnection()} commits it, because
 * JDBC defines {@code setAutoCommit()} during a transaction as committing that transaction; on a pool configured
 * with auto-commit off, nothing is restored and the next, unrelated borrower commits it with its own work.
 *
 * @author <a href="gegastaldi@gmail.com">George Gastaldi</a>
 */
@Tag( FUNCTIONAL )
public class AbandonedTransactionTests {

    private static final Logger logger = getLogger( AbandonedTransactionTests.class.getName() );

    private static final List<String> operations = new CopyOnWriteArrayList<>();

    private static final AtomicBoolean rollbackThrows = new AtomicBoolean();

    @BeforeAll
    static void setup() {
        registerMockDriver( TransactionTrackerConnection.class );
    }

    @AfterAll
    static void teardown() {
        deregisterMockDriver();
    }

    @BeforeEach
    void reset() {
        operations.clear();
        rollbackThrows.set( false );
    }

    // --- //

    @Test
    @DisplayName( "Transaction abandoned by the application is rolled back instead of committed by the auto-commit reset" )
    void abandonedTransactionRolledBackTest() throws SQLException {
        try ( AgroalDataSource dataSource = AgroalDataSource.from( new AgroalDataSourceConfigurationSupplier()
                .connectionPoolConfiguration( cp -> cp.maxSize( 1 ) ) ) ) {

            try ( Connection connection = dataSource.getConnection() ) {
                connection.setAutoCommit( false );
                // the application threw here: close() runs, commit() never does
            }

            logger.info( "Operations on the physical connection: " + operations );

            assertTrue( operations.contains( "rollback()" ), "the abandoned transaction must be rolled back on return" );
            assertTrue( operations.indexOf( "rollback()" ) < operations.lastIndexOf( "setAutoCommit(true)" ),
                    "the rollback must happen before auto-commit is restored, otherwise the reset commits the transaction" );
        }
    }

    @Test
    @DisplayName( "Transaction abandoned on a pool configured with auto-commit off is rolled back" )
    void abandonedTransactionOnAutoCommitOffPoolTest() throws SQLException {
        try ( AgroalDataSource dataSource = AgroalDataSource.from( new AgroalDataSourceConfigurationSupplier()
                .connectionPoolConfiguration( cp -> cp.maxSize( 1 ).connectionFactoryConfiguration( cf -> cf.autoCommit( false ) ) ) ) ) {

            try ( Connection connection = dataSource.getConnection() ) {
                assertFalse( connection.getAutoCommit() );
                // the application threw here: close() runs, commit() never does
            }

            logger.info( "Operations on the physical connection: " + operations );

            assertTrue( operations.contains( "rollback()" ), "the abandoned transaction must be rolled back on return" );
        }
    }

    @Test
    @DisplayName( "A connection returned in auto-commit mode is not rolled back" )
    void autoCommitConnectionNotRolledBackTest() throws SQLException {
        try ( AgroalDataSource dataSource = AgroalDataSource.from( new AgroalDataSourceConfigurationSupplier()
                .connectionPoolConfiguration( cp -> cp.maxSize( 1 ) ) ) ) {

            dataSource.getConnection().close();

            logger.info( "Operations on the physical connection: " + operations );

            assertFalse( operations.contains( "rollback()" ), "there is no transaction to roll back in auto-commit mode" );
        }
    }

    @Test
    @DisplayName( "A connection is not returned to the pool when the rollback fails" )
    void rollbackFailureFlushesConnectionTest() throws SQLException {
        try ( AgroalDataSource dataSource = AgroalDataSource.from( new AgroalDataSourceConfigurationSupplier().metricsEnabled()
                .connectionPoolConfiguration( cp -> cp.maxSize( 1 ) ) ) ) {

            rollbackThrows.set( true );
            try ( Connection connection = dataSource.getConnection() ) {
                connection.setAutoCommit( false );
            }
            rollbackThrows.set( false );

            // the transaction state of that connection is unknown, so it must not be handed to another caller
            dataSource.getConnection().close();
            assertEquals( 2, dataSource.getMetrics().creationCount(), "the connection that failed to roll back must not be reused" );
        }
    }

    // --- //

    public static class TransactionTrackerConnection implements MockConnection {

        private boolean autoCommit = true;

        @Override
        public void setAutoCommit(boolean autoCommit) {
            this.autoCommit = autoCommit;
            operations.add( "setAutoCommit(" + autoCommit + ")" );
        }

        @Override
        public boolean getAutoCommit() {
            return autoCommit;
        }

        @Override
        public void commit() {
            operations.add( "commit()" );
        }

        @Override
        public void rollback() throws SQLException {
            operations.add( "rollback()" );
            if ( rollbackThrows.get() ) {
                throw new SQLException( "Can't rollback!" );
            }
        }
    }
}
