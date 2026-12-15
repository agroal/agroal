// Copyright (C) 2017 Red Hat, Inc. and individual contributors as indicated by the @author tags.
// You may not use this file except in compliance with the Apache License, Version 2.0.

package io.agroal.test.narayana;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.narayana.NarayanaTransactionIntegration;
import io.agroal.test.MockConnection;
import jakarta.transaction.TransactionManager;
import jakarta.transaction.TransactionSynchronizationRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Logger;

import static io.agroal.test.AgroalTestGroup.FUNCTIONAL;
import static io.agroal.test.AgroalTestGroup.TRANSACTION;
import static io.agroal.test.MockDriver.deregisterMockDriver;
import static io.agroal.test.MockDriver.registerMockDriver;
import static java.util.Collections.frequency;
import static java.util.logging.Logger.getLogger;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * AG-333 - The rollback that discards an abandoned transaction must not fire for connections whose transaction was
 * driven by the transaction integration: the transaction manager has already completed the branch by the time the
 * connection is returned.
 * <p>
 * This is the case Hibernate exercises on every single transaction, as it is configured with
 * {@code DELAYED_ACQUISITION_AND_RELEASE_BEFORE_TRANSACTION_COMPLETION} and therefore closes the connection, with
 * auto-commit off, while the transaction is still live.
 *
 * @author <a href="gegastaldi@gmail.com">George Gastaldi</a>
 */
@Tag( FUNCTIONAL )
@Tag( TRANSACTION )
public class AbandonedTransactionEnlistmentTests {

    private static final Logger logger = getLogger( AbandonedTransactionEnlistmentTests.class.getName() );

    private static final List<String> operations = new CopyOnWriteArrayList<>();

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
    }

    // --- //

    private static AgroalDataSource enlistingDataSource() throws Exception {
        TransactionManager txManager = com.arjuna.ats.jta.TransactionManager.transactionManager();
        TransactionSynchronizationRegistry txSyncRegistry = new com.arjuna.ats.internal.jta.transaction.arjunacore.TransactionSynchronizationRegistryImple();

        return AgroalDataSource.from( new AgroalDataSourceConfigurationSupplier()
                .connectionPoolConfiguration( cp -> cp
                        .maxSize( 1 )
                        .transactionIntegration( new NarayanaTransactionIntegration( txManager, txSyncRegistry ) ) ) );
    }

    @Test
    @DisplayName( "A committed transaction is not rolled back when the connection returns to the pool" )
    void committedTransactionNotRolledBackTest() throws Exception {
        TransactionManager txManager = com.arjuna.ats.jta.TransactionManager.transactionManager();

        try ( AgroalDataSource dataSource = enlistingDataSource() ) {
            txManager.begin();
            // Hibernate closes the connection before the transaction completes
            dataSource.getConnection().close();
            txManager.commit();

            logger.info( "Operations on the physical connection: " + operations );

            assertEquals( 1, frequency( operations, "commit()" ), "the transaction manager must have committed exactly once" );
            assertEquals( 0, frequency( operations, "rollback()" ), "the pool must not roll back a transaction the transaction manager completed" );
        }
    }

    @Test
    @DisplayName( "A rolled back transaction is not rolled back a second time when the connection returns to the pool" )
    void rolledBackTransactionNotRolledBackTwiceTest() throws Exception {
        TransactionManager txManager = com.arjuna.ats.jta.TransactionManager.transactionManager();

        try ( AgroalDataSource dataSource = enlistingDataSource() ) {
            txManager.begin();
            dataSource.getConnection().close();
            txManager.rollback();

            logger.info( "Operations on the physical connection: " + operations );

            assertEquals( 1, frequency( operations, "rollback()" ), "the transaction manager must have rolled back exactly once" );
        }
    }

    @Test
    @DisplayName( "A transaction abandoned after the connection was used outside a transaction is still rolled back" )
    void abandonedAfterEnlistmentStillRolledBackTest() throws Exception {
        TransactionManager txManager = com.arjuna.ats.jta.TransactionManager.transactionManager();

        try ( AgroalDataSource dataSource = enlistingDataSource() ) {
            txManager.begin();
            dataSource.getConnection().close();
            txManager.commit();

            operations.clear();

            // same physical connection, this time used outside of any transaction
            try ( Connection connection = dataSource.getConnection() ) {
                connection.setAutoCommit( false );
                // the application threw here: close() runs, commit() never does
            }

            logger.info( "Operations on the physical connection: " + operations );

            assertEquals( 1, frequency( operations, "rollback()" ), "an application managed transaction must still be rolled back" );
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
        public void rollback() {
            operations.add( "rollback()" );
        }
    }
}
