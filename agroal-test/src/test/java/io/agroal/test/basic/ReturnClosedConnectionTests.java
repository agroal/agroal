// Copyright (C) 2017 Red Hat, Inc. and individual contributors as indicated by the @author tags.
// You may not use this file except in compliance with the Apache License, Version 2.0.

package io.agroal.test.basic;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.cache.ConnectionCache;
import io.agroal.api.configuration.AgroalConnectionPoolConfiguration.ConnectionValidator;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.test.MockConnection;
import io.agroal.test.MockStatement;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import static io.agroal.api.configuration.AgroalConnectionPoolConfiguration.ExceptionSorter.fatalExceptionSorter;
import static io.agroal.test.AgroalTestGroup.FUNCTIONAL;
import static io.agroal.test.MockDriver.deregisterMockDriver;
import static io.agroal.test.MockDriver.registerMockDriver;
import static java.time.Duration.ZERO;
import static java.lang.System.nanoTime;
import static java.time.Duration.ofMillis;
import static java.util.logging.Logger.getLogger;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * AG-330 - A proxy or database node draining clients gracefully closes a connection as soon as its current
 * transaction ends. The application sees no error, because it issues nothing else on that connection before
 * returning it, and a peer-initiated TCP close is silent.
 *
 * @author <a href="lbarreiro@redhat.com">Luis Barreiro</a>
 */
@Tag( FUNCTIONAL )
public class ReturnClosedConnectionTests {

    static final Logger logger = getLogger( ReturnClosedConnectionTests.class.getName() );

    @BeforeAll
    static void setup() {
        registerMockDriver( DrainedConnection.class );
    }

    @AfterAll
    static void teardown() {
        deregisterMockDriver();
    }

    // --- //

    @Test
    @DisplayName( "a connection whose reset fails on return is not handed out again" )
    void resetFailureRemovesConnection() throws Exception {
        // no connectionValidator and the default (empty) exception sorter: nothing here classifies the failure as fatal
        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp.maxSize( 1 ) );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            try ( Connection connection = dataSource.getConnection() ) {
                // the configured default is autoCommit = true, so this dirties the attribute and
                // resetConnection() has to put it back, reaching the server, when the connection is returned
                connection.setAutoCommit( false );
                drain( connection );
            }

            logger.info( "The connection was closed by the proxy before being returned to the pool" );

            assertEquals( 1, dataSource.getMetrics().flushCount(), "Expected the connection that failed to reset to be removed" );

            try ( Connection connection = dataSource.getConnection() ) {
                assertNotNull( connection.createStatement(), "Expected a usable connection" );
            }
            assertEquals( 2, dataSource.getMetrics().creationCount(), "Expected the dead connection to be replaced" );
        }
    }

    @Test
    @DisplayName( "a failing endRequest() does not skip the connection reset" )
    void endRequestFailureDoesNotSkipReset() throws Exception {
        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp.maxSize( 1 ) );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            DrainedConnection raw;
            try ( Connection connection = dataSource.getConnection() ) {
                raw = connection.unwrap( DrainedConnection.class );
                raw.failOnEndRequest();
                connection.setAutoCommit( false );
            }

            // endRequest() threw, but the reset still ran and put the attribute back
            assertTrue( raw.getAutoCommit(), "Expected autoCommit to be reset to the configured default" );
            assertEquals( 3, raw.autoCommitSets(), "Expected setAutoCommit on creation, from the application and on the reset" );
        }
    }

    @Test
    @DisplayName( "a throwing getWarnings() on return keeps the connection" )
    void warningsFailureKeepsConnection() throws Exception {
        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp.maxSize( 1 ) );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            try ( Connection connection = dataSource.getConnection() ) {
                connection.unwrap( DrainedConnection.class ).failOnGetWarnings();
            }

            // reading warnings is not restoring state for the next user: whether the connection survives is
            // the ExceptionSorter's call, and the default one keeps it
            assertEquals( 0, dataSource.getMetrics().flushCount(), "Expected the connection to be kept" );

            try ( Connection connection = dataSource.getConnection() ) {
                assertNotNull( connection.createStatement(), "Expected a usable connection" );
            }
            assertEquals( 1, dataSource.getMetrics().creationCount(), "Expected the connection to be reused" );
        }
    }

    // --- the borrow window //

    @Test
    @DisplayName( "after a dead connection is found, the pool validates on borrow for a window" )
    void borrowWindowCatchesTheOtherDeadConnections() throws Exception {
        int MAX_SIZE = 3;

        try ( AgroalDataSource dataSource = AgroalDataSource.from( windowConfiguration( MAX_SIZE, ofMillis( 5000 ) ) ) ) {
            // the drain starts while the pool is busy, so every connection in it is closed by the proxy
            drainWholePool( dataSource, MAX_SIZE );

            int failures = borrowAndUse( dataSource, MAX_SIZE );

            // the first borrow after the drain is the casualty that opens the window: nothing told the pool before
            assertEquals( 1, failures, "Expected only the connection that opened the window to fail" );
            assertEquals( 2, dataSource.getMetrics().invalidCount(), "Expected the other dead connections to fail validation on borrow" );
            assertEquals( MAX_SIZE + 1, dataSource.getMetrics().creationCount(), "Expected a single replacement connection" );
        }
    }

    @Test
    @DisplayName( "the borrow window replaces only the dead connections" )
    void borrowWindowKeepsHealthyConnections() throws Exception {
        int MAX_SIZE = 3;

        try ( AgroalDataSource dataSource = AgroalDataSource.from( windowConfiguration( MAX_SIZE, ofMillis( 5000 ) ) ) ) {
            // a single node going away takes only its own connections: the other two are healthy
            List<Connection> held = new ArrayList<>();
            for ( int i = 0; i < MAX_SIZE; i++ ) {
                held.add( dataSource.getConnection() );
            }
            drain( held.get( 0 ) );

            // returning only the dead one makes it the single connection the pool can hand out, so the casualty
            // that opens the window is this one regardless of the order the pool scans its connections in
            held.remove( 0 ).close();
            assertEquals( 1, borrowAndUse( dataSource, 1 ), "Expected the dead connection to be handed out once" );

            for ( Connection connection : held ) {
                connection.close();
            }
            logger.info( "The connection closed by the proxy is gone, the other two are healthy and back in the pool" );

            assertEquals( 0, borrowAndUse( dataSource, 2 * MAX_SIZE ), "Expected the healthy connections to work" );
            assertEquals( 0, dataSource.getMetrics().invalidCount(), "Expected no healthy connection to fail validation" );
            assertEquals( MAX_SIZE, dataSource.getMetrics().creationCount(), "Expected the healthy connections to be kept, not replaced" );
        }
    }

    @Test
    @DisplayName( "the borrow window expires" )
    void borrowWindowExpires() throws Exception {
        int WINDOW_MS = 100;
        AtomicInteger validations = new AtomicInteger();

        AgroalDataSourceConfigurationSupplier configurationSupplier = windowConfiguration( 1, ofMillis( WINDOW_MS ) )
                .connectionPoolConfiguration( cp -> cp.connectionValidator( countingValidator( validations ) ) );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            drainWholePool( dataSource, 1 );
            assertEquals( 1, borrowAndUse( dataSource, 1 ), "Expected the dead connection to be handed out once" );

            validations.set( 0 );
            assertEquals( 0, borrowAndUse( dataSource, 1 ) );
            assertTrue( validations.get() > 0, "Expected validation on borrow while inside the window" );

            logger.info( "Sleeping past the borrow window" );
            Thread.sleep( 4 * WINDOW_MS );

            validations.set( 0 );
            assertEquals( 0, borrowAndUse( dataSource, 1 ) );
            assertEquals( 0, validations.get(), "Expected no validation on borrow once the window expired" );
        }
    }

    @Test
    @DisplayName( "the borrow window is not extended by the validations it causes" )
    void borrowWindowNotExtendedByItsOwnValidations() throws Exception {
        int WINDOW_MS = 100;
        AtomicInteger validations = new AtomicInteger();

        AgroalDataSourceConfigurationSupplier configurationSupplier = windowConfiguration( 1, ofMillis( WINDOW_MS ) )
                .connectionPoolConfiguration( cp -> cp.connectionValidator( countingValidator( validations ) ) );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            drainWholePool( dataSource, 1 );
            assertEquals( 1, borrowAndUse( dataSource, 1 ), "Expected the dead connection to be handed out once" );

            // Keep failing validation on borrow for longer than the window: the proxy closes every connection it
            // hands back, so each borrow inside the window finds the pooled one dead and replaces it.
            long deadline = nanoTime() + 3L * WINDOW_MS * 1_000_000L;
            while ( nanoTime() - deadline < 0 ) {
                try ( Connection connection = dataSource.getConnection() ) {
                    drain( connection );
                }
            }

            logger.info( "The window opened well over " + WINDOW_MS + "ms ago and only its own validations failed since" );

            validations.set( 0 );
            try ( Connection connection = dataSource.getConnection() ) {
                drain( connection );
            }
            assertEquals( 0, validations.get(), "Expected the window to have expired: a validation it caused must not extend it" );
        }
    }

    @Test
    @DisplayName( "the borrow window is disabled by default" )
    void borrowWindowDisabledByDefault() throws Exception {
        AtomicInteger validations = new AtomicInteger();

        AgroalDataSourceConfigurationSupplier configurationSupplier = windowConfiguration( 1, ZERO )
                .connectionPoolConfiguration( cp -> cp.connectionValidator( countingValidator( validations ) ) );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            drainWholePool( dataSource, 1 );
            assertEquals( 1, borrowAndUse( dataSource, 1 ) );

            validations.set( 0 );
            assertEquals( 0, borrowAndUse( dataSource, 1 ) );
            assertEquals( 0, validations.get(), "Expected no validation on borrow with the window disabled" );
        }
    }

    @Test
    @DisplayName( "a negative borrow window is rejected" )
    void negativeBorrowWindowRejected() {
        IllegalArgumentException e = assertThrows( IllegalArgumentException.class,
                () -> windowConfiguration( 1, ofMillis( -1 ) ).get() );
        assertEquals( "Validation failure borrow window must not be negative", e.getMessage() );
    }

    // --- //

    // The thread-local connection cache is turned off on purpose: it pins one connection per thread, which would
    // keep a single-threaded test from ever reaching the connections the proxy closed.
    private static AgroalDataSourceConfigurationSupplier windowConfiguration(int maxSize, Duration window) {
        return new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .maxSize( maxSize )
                        .connectionCache( ConnectionCache.none() )
                        .exceptionSorter( fatalExceptionSorter() )
                        .connectionValidator( ConnectionValidator.defaultValidator() )
                        .validationFailureBorrowWindow( window )
                );
    }

    private static ConnectionValidator countingValidator(AtomicInteger counter) {
        return connection -> {
            counter.incrementAndGet();
            try {
                return connection.isValid( 0 );
            } catch ( SQLException e ) {
                return false;
            }
        };
    }

    // Borrows and uses a connection the given number of times, returning how many of those failed
    private static int borrowAndUse(AgroalDataSource dataSource, int times) throws SQLException {
        int failures = 0;
        for ( int i = 0; i < times; i++ ) {
            try ( Connection connection = dataSource.getConnection() ) {
                connection.createStatement();
            } catch ( SQLException expected ) {
                failures++;
            }
        }
        return failures;
    }

    // Fills the pool to maxSize and has the proxy close every connection in it, the way a drain that starts while
    // the pool is busy does. The connections are held so that the pool really does open maxSize of them.
    private static void drainWholePool(AgroalDataSource dataSource, int maxSize) throws SQLException {
        List<Connection> held = new ArrayList<>();
        for ( int i = 0; i < maxSize; i++ ) {
            held.add( dataSource.getConnection() );
        }
        for ( Connection connection : held ) {
            drain( connection );
        }
        for ( Connection connection : held ) {
            connection.close();
        }
    }

    private static void drain(Connection connection) throws SQLException {
        connection.unwrap( DrainedConnection.class ).drain();
    }

    // --- //

    /**
     * A connection that the proxy closes once the transaction it carries ends. {@link #drain()} stands for that
     * close. The driver has no way to know before it writes to the socket again, so {@code isClosed()} keeps
     * reporting false, matching a peer-closed TCP connection: only a round trip detects it.
     */
    public static class DrainedConnection implements MockConnection {

        private final AtomicBoolean drained = new AtomicBoolean();
        private final AtomicBoolean failEndRequest = new AtomicBoolean();
        private final AtomicBoolean failGetWarnings = new AtomicBoolean();
        private final AtomicInteger autoCommitSets = new AtomicInteger();

        private volatile boolean autoCommit;

        public void drain() {
            drained.set( true );
        }

        public void failOnEndRequest() {
            failEndRequest.set( true );
        }

        public void failOnGetWarnings() {
            failGetWarnings.set( true );
        }

        public int autoCommitSets() {
            return autoCommitSets.get();
        }

        @Override
        @SuppressWarnings( "unchecked" )
        public <T> T unwrap(Class<T> target) {
            return (T) this;
        }

        @Override
        public boolean isWrapperFor(Class<?> target) {
            return target.isInstance( this );
        }

        @Override
        public boolean getAutoCommit() {
            return autoCommit;
        }

        @Override
        public void setAutoCommit(boolean autoCommit) throws SQLException {
            autoCommitSets.incrementAndGet();
            checkOpen();
            this.autoCommit = autoCommit;
        }

        @Override
        public void endRequest() throws SQLException {
            if ( failEndRequest.get() ) {
                throw new SQLException( "endRequest() not supported on this connection" );
            }
        }

        @Override
        public SQLWarning getWarnings() throws SQLException {
            if ( failGetWarnings.get() ) {
                throw new SQLException( "This one is sneaky!" );
            }
            return null;
        }

        @Override
        public boolean isValid(int timeout) {
            return !drained.get();
        }

        @Override
        public Statement createStatement() throws SQLException {
            checkOpen();
            return new MockStatement.Empty();
        }

        private void checkOpen() throws SQLException {
            if ( drained.get() ) {
                throw new SQLException( "Communications link failure: the connection was closed by the proxy" );
            }
        }
    }
}
