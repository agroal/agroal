// Copyright (C) 2017 Red Hat, Inc. and individual contributors as indicated by the @author tags.
// You may not use this file except in compliance with the Apache License, Version 2.0.

package io.agroal.test.basic;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.AgroalDataSourceListener;
import io.agroal.api.configuration.AgroalConnectionPoolConfiguration;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.test.MockConnection;
import io.agroal.test.MockStatement;
import io.agroal.test.MockDataSource;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Logger;

import static io.agroal.test.AgroalTestGroup.FUNCTIONAL;
import static io.agroal.test.MockDriver.deregisterMockDriver;
import static io.agroal.test.MockDriver.registerMockDriver;
import static java.text.MessageFormat.format;
import static java.time.Duration.ofMillis;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.logging.Logger.getLogger;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * @author <a href="lbarreiro@redhat.com">Luis Barreiro</a>
 */
@Tag( FUNCTIONAL )
public class ValidationTests {

    static final Logger logger = getLogger( ValidationTests.class.getName() );

    @BeforeAll
    static void setupMockDriver() {
        registerMockDriver( ValidationThrowsConnection.class );
    }

    @AfterAll
    static void teardown() {
        deregisterMockDriver();
    }

    // --- //

    @Test
    @DisplayName( "validation throws fatal exception" )
    void validationThrowsTest() throws Exception {
        int MAX_POOL_SIZE = 3, VALIDATION_MS = 1000, IDLE_VALIDATION_MS = 100;

        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( MAX_POOL_SIZE )
                        .maxSize( MAX_POOL_SIZE )
                        .validationTimeout( ofMillis( VALIDATION_MS ) )
                        .idleValidationTimeout( ofMillis( IDLE_VALIDATION_MS ) )
                        .acquisitionTimeout( ofMillis( 2 * VALIDATION_MS ) )
                        .connectionValidator( connection -> {
                            try {
                                return connection.isValid( 0 );
                            } catch ( SQLException e ) {
                                throw new RuntimeException( e ); // unsafe validator
                            }
                        } )
                        .exceptionSorter( AgroalConnectionPoolConfiguration.ExceptionSorter.fatalExceptionSorter() )
                );

        InvalidationListener listener = new InvalidationListener( MAX_POOL_SIZE );
        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier, listener ) ) {

            logger.info( format( "Awaiting for validation of all the {0} connections on the pool", MAX_POOL_SIZE ) );
            listener.awaitValidation( 3 * VALIDATION_MS );

            // With flush-on-first-failure, only the first connection is validated (and found invalid).
            // The remaining connections are flushed directly without validation.
            long invalidCount = dataSource.getMetrics().invalidCount();
            long flushCount = dataSource.getMetrics().flushCount();
            assertEquals( MAX_POOL_SIZE, invalidCount + flushCount, "Expected all connections removed (invalid + flush)" );
            assertEquals( 0, dataSource.getMetrics().availableCount(), "Expected no available connections" );

            long creationsBefore = dataSource.getMetrics().creationCount();
            try ( Connection connection = dataSource.getConnection() ) {
                assertNotNull( connection.getSchema(), "Expected non null value" );
                assertEquals( creationsBefore + 1, dataSource.getMetrics().creationCount(), "Expected connection creation" );
            }

            logger.info( format( "Short sleep to trigger idle validation" ) );
            Thread.sleep( 2 * IDLE_VALIDATION_MS );

            long invalidsBefore = dataSource.getMetrics().invalidCount();
            long creationsBefore2 = dataSource.getMetrics().creationCount();
            try ( Connection connection = dataSource.getConnection() ) {
                assertNotNull( connection.getSchema(), "Expected non null value" );
                assertEquals( invalidsBefore + 1, dataSource.getMetrics().invalidCount(), "Expected connection invalid count" );
                assertEquals( creationsBefore2 + 1, dataSource.getMetrics().creationCount(), "Expected connection creation" );
            }
        }
    }

    @Test
    @DisplayName( "idle validation test" )
    void idleValidationTest() throws Exception {
        int POOL_SIZE = 1, IDLE_VALIDATION_MS = 100, TIMEOUT_MS = 1000;

        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( POOL_SIZE )
                        .maxSize( POOL_SIZE )
                        .idleValidationTimeout( ofMillis( IDLE_VALIDATION_MS ) )
                        .acquisitionTimeout( ofMillis( TIMEOUT_MS ) )
                        .connectionValidator( AgroalConnectionPoolConfiguration.ConnectionValidator.emptyValidator() )
                );

        BeforeValidationListener listener = new BeforeValidationListener();
        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier, listener ) ) {

            logger.info( format( "Short sleep to trigger idle validation" ) );
            Thread.sleep( 2 * IDLE_VALIDATION_MS );

            assertEquals( POOL_SIZE, dataSource.getMetrics().availableCount(), "Expected connection available count" );
            assertEquals( 0, dataSource.getMetrics().invalidCount(), "Expected connection invalid count" );
            assertEquals( 0, listener.getValidationAttempts(), "Expected validation count" );

            try ( Connection c = dataSource.getConnection() ) {
                assertEquals( 1, listener.getValidationAttempts(), "Expected validation count" );
                logger.info( "Got valid idle connection " + c);
            }

            assertEquals( POOL_SIZE, dataSource.getMetrics().availableCount(), "Expected connection available count" );
            assertEquals( 1, dataSource.getMetrics().acquireCount(), "Expected connection acquire count" );
            assertEquals( 0, dataSource.getMetrics().invalidCount(), "Expected connection invalid count" );
        }
    }

    // --- //

    private static class InvalidationListener implements AgroalDataSourceListener {
        private final CountDownLatch latch;

        @SuppressWarnings( "WeakerAccess" )
        InvalidationListener(int validationCount) {
            latch = new CountDownLatch( validationCount );
        }

        @Override
        public void onConnectionInvalid(Connection connection) {
            latch.countDown();
        }

        @Override
        public void onConnectionFlush(Connection connection) {
            latch.countDown();
        }

        void awaitValidation(int timeoutMS) {
            try {
                if ( !latch.await( timeoutMS, MILLISECONDS ) ) {
                    fail( format( "Validation of {0} connections", latch.getCount() ) );
                }
            } catch ( InterruptedException e ) {
                fail( "Test fail due to interrupt" );
            }
        }
    }

    private static class BeforeValidationListener implements AgroalDataSourceListener {
        private final AtomicInteger counter = new AtomicInteger( 0 );

        @SuppressWarnings( "WeakerAccess" )
        BeforeValidationListener() {
        }

        @Override
        public void beforeConnectionValidation(Connection connection) {
            counter.incrementAndGet();
        }

        int getValidationAttempts() {
            return counter.get();
        }

    }

    @Test
    @DisplayName( "sqlValidator with network timeout" )
    void sqlValidatorWithNetworkTimeoutTest() throws Exception {
        int POOL_SIZE = 1, TIMEOUT_MS = 1000;

        deregisterMockDriver();
        registerMockDriver( NetworkTimeoutTrackingConnection.class );
        try {
            AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                    .connectionPoolConfiguration( cp -> cp
                            .initialSize( POOL_SIZE )
                            .maxSize( POOL_SIZE )
                            .acquisitionTimeout( ofMillis( TIMEOUT_MS ) )
                            .validateOnBorrow( true )
                            .connectionValidator( AgroalConnectionPoolConfiguration.ConnectionValidator.sqlValidator( "SELECT 1", Duration.ofSeconds( 5 ) ) )
                    );

            try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
                try ( Connection connection = dataSource.getConnection() ) {
                    assertNotNull( connection, "Expected non-null connection" );

                    NetworkTimeoutTrackingConnection trackingConnection = connection.unwrap( NetworkTimeoutTrackingConnection.class );
                    assertEquals( 5, trackingConnection.lastStatement.queryTimeout, "Expected query timeout to be set" );
                    assertEquals( "SELECT 1", trackingConnection.lastStatement.executedSql, "Expected SQL to be executed" );
                    assertEquals( 0, trackingConnection.getNetworkTimeout(), "Expected network timeout to be restored" );
                    assertTrue( trackingConnection.networkTimeoutWasSet, "Expected network timeout to have been set during validation" );
                    assertEquals( 10000, trackingConnection.networkTimeoutDuringValidation, "Expected network timeout to include 5s buffer" );
                }
            }
        } finally {
            deregisterMockDriver();
            registerMockDriver( ValidationThrowsConnection.class );
        }
    }

    // --- //

    public static class NetworkTimeoutTrackingConnection implements MockConnection {

        private int networkTimeout;
        boolean networkTimeoutWasSet;
        int networkTimeoutDuringValidation;
        TrackingStatement lastStatement;

        @Override
        public void setNetworkTimeout(Executor executor, int milliseconds) throws SQLException {
            networkTimeout = milliseconds;
            if ( milliseconds > 0 ) {
                networkTimeoutWasSet = true;
                networkTimeoutDuringValidation = milliseconds;
            }
        }

        @Override
        public int getNetworkTimeout() throws SQLException {
            return networkTimeout;
        }

        @Override
        public Statement createStatement() throws SQLException {
            lastStatement = new TrackingStatement();
            return lastStatement;
        }

        @SuppressWarnings( "unchecked" )
        @Override
        public <T> T unwrap(Class<T> target) throws SQLException {
            return (T) this;
        }
    }

    public static class TrackingStatement implements MockStatement {

        int queryTimeout;
        String executedSql;

        @Override
        public void setQueryTimeout(int seconds) throws SQLException {
            queryTimeout = seconds;
        }

        @Override
        public boolean execute(String sql) throws SQLException {
            executedSql = sql;
            return false;
        }
    }

    @Test
    @DisplayName( "flush all idle connections on first validation failure" )
    void flushOnFirstValidationFailureTest() throws Exception {
        int POOL_SIZE = 10, VALIDATION_MS = 500, BLOCK_MS = 200;

        // Reset stale flag before test
        SlowStaleConnection.stale.set( false );

        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( POOL_SIZE )
                        .maxSize( POOL_SIZE )
                        .minSize( 0 )
                        .validationTimeout( ofMillis( VALIDATION_MS ) )
                        .connectionValidator( AgroalConnectionPoolConfiguration.ConnectionValidator.defaultValidator() )
                        .connectionFactoryConfiguration( cf -> cf.connectionProviderClass( SlowStaleDataSource.class ) )
                );

        // Count both flush (for connections flushed without validation) and invalid (for the first connection that fails validation)
        CountDownLatch removedLatch = new CountDownLatch( POOL_SIZE );
        AgroalDataSourceListener listener = new AgroalDataSourceListener() {
            @Override
            public void onConnectionFlush(Connection connection) {
                removedLatch.countDown();
            }

            @Override
            public void onConnectionInvalid(Connection connection) {
                removedLatch.countDown();
            }
        };

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier, listener ) ) {
            // Wait for initial fill to complete on background thread
            Thread.sleep( 100 );
            assertEquals( POOL_SIZE, dataSource.getMetrics().creationCount(), "All connections should be created" );

            // Make all connections stale — isValid() will now block for BLOCK_MS then return false
            SlowStaleConnection.stale.set( true );

            logger.info( format( "Stale flag set. Waiting for background validation to trigger (interval: {0}ms, block: {1}ms)", VALIDATION_MS, BLOCK_MS ) );
            long start = System.nanoTime();

            // Wait for all connections to be removed (flushed or invalidated).
            // Background validation runs every VALIDATION_MS. After detecting the first stale connection,
            // it should flush all remaining idle connections without calling isValid() on each.
            boolean flushed = removedLatch.await( 3 * VALIDATION_MS, MILLISECONDS );
            long elapsed = ( System.nanoTime() - start ) / 1_000_000;

            assertTrue( flushed, "All connections should have been flushed" );
            logger.info( format( "All {0} connections flushed in {1}ms", POOL_SIZE, elapsed ) );

            // The key assertion: elapsed time should be much less than POOL_SIZE * BLOCK_MS
            // Without the fix, it would take at least POOL_SIZE * BLOCK_MS = 2000ms
            // With the fix, only 1 connection is validated (BLOCK_MS), the rest are flushed immediately
            long worstCaseWithoutFix = (long) POOL_SIZE * BLOCK_MS;
            assertTrue( elapsed < worstCaseWithoutFix,
                    format( "Flush should complete faster than sequential validation of all connections. Elapsed: {0}ms, worst case without fix: {1}ms", elapsed, worstCaseWithoutFix ) );
        }
    }

    // --- //

    public static class SlowStaleDataSource implements MockDataSource {

        @Override
        public Connection getConnection() throws SQLException {
            return new SlowStaleConnection();
        }
    }

    public static class SlowStaleConnection implements MockConnection {

        static final AtomicBoolean stale = new AtomicBoolean( false );

        @Override
        public String getSchema() throws SQLException {
            return "slow_stale";
        }

        @Override
        public boolean isValid(int timeout) throws SQLException {
            if ( stale.get() ) {
                try {
                    // Simulate socket read timeout on a broken connection
                    Thread.sleep( 200 );
                } catch ( InterruptedException e ) {
                    Thread.currentThread().interrupt();
                }
                return false;
            }
            return true;
        }
    }

    // --- //

    @Test
    @DisplayName( "stale pool detection does not create connections beyond max size" )
    void stalePoolBoundedRecreationTest() throws Exception {
        int MAX_SIZE = 10, MIN_SIZE = 2, VALIDATION_MS = 100, RUN_MS = 1500;

        CountingConnection.reset();

        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( MIN_SIZE )
                        .minSize( MIN_SIZE )
                        .maxSize( MAX_SIZE )
                        .validateOnBorrow( true )
                        .validationTimeout( ofMillis( VALIDATION_MS ) )
                        .acquisitionTimeout( ofMillis( 1000 ) )
                        .connectionValidator( AgroalConnectionPoolConfiguration.ConnectionValidator.defaultValidator() )
                        .connectionFactoryConfiguration( cf -> cf.connectionProviderClass( CountingDataSource.class ) )
                );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            AtomicBoolean running = new AtomicBoolean( true );
            AtomicInteger acquisitions = new AtomicInteger();
            AtomicInteger failures = new AtomicInteger();

            // A single thread that borrows and returns connections without pause (think of a monitoring poller).
            // Together with a pool at minSize this is the worst case for the stale pool handling: every borrowed
            // connection is discarded and immediately recreated.
            Thread borrower = new Thread( () -> {
                while ( running.get() ) {
                    try ( Connection connection = dataSource.getConnection() ) {
                        acquisitions.incrementAndGet();
                    } catch ( SQLException e ) {
                        failures.incrementAndGet();
                    }
                }
            }, "borrower" );
            borrower.start();
            try {                Thread.sleep( 300 );

                // a single idle validation fails: the pool is stale and all its connections are to be replaced
                CountingConnection.failNextIdleValidation.set( true );
                assertTrue( waitFor( () -> !CountingConnection.failNextIdleValidation.get(), 20 * VALIDATION_MS ), "Idle validation should have failed once" );
                Thread.sleep( RUN_MS ); // keep borrowing while the stale pool is being replaced
                running.set( false );
                borrower.join();
                // let the housekeeping thread destroy the discarded connections
                waitFor( () -> dataSource.getMetrics().availableCount() == CountingConnection.opened.get() - CountingConnection.closed.get(), 2000 );

                logger.info( format( "Acquisitions: {0}, failures: {1}, created: {2}, destroyed: {3}, max open: {4}, open: {5}",
                        acquisitions.get(), failures.get(), dataSource.getMetrics().creationCount(), dataSource.getMetrics().destroyCount(),
                        CountingConnection.maxOpen.get(), CountingConnection.opened.get() - CountingConnection.closed.get() ) );

                assertEquals( 0, failures.get(), "Acquisitions should not fail" );
                assertTrue( acquisitions.get() > 0, "Connections should have been acquired" );
                assertTrue( dataSource.getMetrics().creationCount() <= MAX_SIZE,
                        format( "Replacing a stale pool should not create more than max size connections. Created: {0}", dataSource.getMetrics().creationCount() ) );
                assertTrue( CountingConnection.maxOpen.get() <= MAX_SIZE,
                        format( "Physical connections should never exceed max size. Max open: {0}", CountingConnection.maxOpen.get() ) );
                assertEquals( dataSource.getMetrics().availableCount(), CountingConnection.opened.get() - CountingConnection.closed.get(),
                        "Every open physical connection should be in the pool" );
            } finally {
                running.set( false );
                borrower.join();
            }
        }
    }

    @Test
    @DisplayName( "stale connections discarded on acquisition while the pool is being flushed are not left behind" )
    void stalePoolDiscardRaceTest() throws Exception {
        int POOL_SIZE = 10, VALIDATION_MS = 10, BORROWERS = 6, ROUNDS = 50;

        CountingConnection.reset();

        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( POOL_SIZE )
                        .minSize( POOL_SIZE )
                        .maxSize( POOL_SIZE )
                        .validateOnBorrow( true )
                        .validationTimeout( ofMillis( VALIDATION_MS ) )
                        .acquisitionTimeout( ofMillis( 1000 ) )
                        .connectionValidator( AgroalConnectionPoolConfiguration.ConnectionValidator.defaultValidator() )
                        .connectionFactoryConfiguration( cf -> cf.connectionProviderClass( CountingDataSource.class ) )
                );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            AtomicBoolean running = new AtomicBoolean( true );
            AtomicInteger failures = new AtomicInteger();

            // Several threads borrowing without pause while the pool is flushed many times: the discard of a stale
            // connection on acquisition races the graceful flush of the same connection on the housekeeping thread.
            Thread[] borrowers = new Thread[BORROWERS];
            for ( int i = 0; i < BORROWERS; i++ ) {
                borrowers[i] = new Thread( () -> {
                    while ( running.get() ) {
                        try ( Connection connection = dataSource.getConnection() ) {
                            connection.getSchema();
                        } catch ( Exception e ) {
                            failures.incrementAndGet();
                        }
                    }
                }, "borrower-" + i );
                borrowers[i].start();
            }
            try {                Thread.sleep( 200 );

                int rounds = 0;
                while ( rounds < ROUNDS ) {
                    CountingConnection.failNextIdleValidation.set( true );
                    if ( !waitFor( () -> !CountingConnection.failNextIdleValidation.get(), 100 * VALIDATION_MS ) ) {
                        break; // no idle connection left to validate: the pool has lost its connections (asserted below)
                    }
                    rounds++;
                    Thread.sleep( 2 * VALIDATION_MS );
                }
                CountingConnection.failNextIdleValidation.set( false );
                running.set( false );
                for ( Thread borrower : borrowers ) {
                    borrower.join();
                }
                // let the housekeeping thread destroy the discarded connections and refill the pool
                waitFor( () -> dataSource.getMetrics().availableCount() == POOL_SIZE && dataSource.getMetrics().availableCount() == CountingConnection.opened.get() - CountingConnection.closed.get(), 2000 );

                logger.info( format( "Rounds: {0}, failures: {1}, created: {2}, destroyed: {3}, max open: {4}, open: {5}, available: {6}",
                        rounds, failures.get(), dataSource.getMetrics().creationCount(), dataSource.getMetrics().destroyCount(),
                        CountingConnection.maxOpen.get(), CountingConnection.opened.get() - CountingConnection.closed.get(), dataSource.getMetrics().availableCount() ) );

                // a connection left behind in FLUSH state is counted by the pool but can never be acquired again: the pool has lost capacity
                Connection[] held = new Connection[POOL_SIZE];
                try {
                    for ( int i = 0; i < POOL_SIZE; i++ ) {
                        try {
                            held[i] = dataSource.getConnection();
                        } catch ( SQLException e ) {
                            fail( format( "Pool of size {0} should hand out {0} connections after {1} rounds, failed on {2}: {3} {4}",
                                    POOL_SIZE, rounds, i + 1, e.getMessage(), dataSource.getMetrics() ) );
                        }
                    }
                } finally {
                    for ( Connection connection : held ) {
                        if ( connection != null ) {
                            connection.close();
                        }
                    }
                }
                assertEquals( ROUNDS, rounds, "Idle validation should have failed in every round" );
                assertEquals( 0, failures.get(), "Acquisitions should not fail" );
                assertTrue( dataSource.getMetrics().creationCount() <= POOL_SIZE * ( ROUNDS + 1 ),
                        format( "Each failure should replace the stale pool at most once. Created: {0}", dataSource.getMetrics().creationCount() ) );
                assertEquals( CountingConnection.opened.get() - CountingConnection.closed.get(), dataSource.getMetrics().availableCount(),
                        "Every open physical connection should be in the pool" );
            } finally {
                running.set( false );
                for ( Thread borrower : borrowers ) {
                    borrower.join();
                }
            }
        }
    }

    @Test
    @DisplayName( "validation that never succeeds does not block the acquisition forever" )
    void borrowValidationNeverSucceedsTest() throws Exception {
        int MAX_SIZE = 10, ACQUISITION_MS = 200, VALIDATION_MS = 300;

        StallingConnection.reset();
        StallingConnection.validationDelayMs.set( VALIDATION_MS );
        StallingConnection.failValidations.set( Integer.MAX_VALUE ); // the database never answers the validation query

        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( 0 )
                        .minSize( 0 )
                        .maxSize( MAX_SIZE )
                        .validateOnBorrow( true )
                        .acquisitionTimeout( ofMillis( ACQUISITION_MS ) )
                        .connectionValidator( AgroalConnectionPoolConfiguration.ConnectionValidator.defaultValidator() )
                        .connectionFactoryConfiguration( cf -> cf.connectionProviderClass( StallingDataSource.class ) )
                );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            AtomicReference<Throwable> error = new AtomicReference<>();
            AtomicBoolean acquired = new AtomicBoolean();

            // On a hang the acquisition never returns, so it cannot be made on the test thread
            Thread borrower = new Thread( () -> {
                try ( Connection connection = dataSource.getConnection() ) {
                    acquired.set( true );
                } catch ( Throwable t ) {
                    error.set( t );
                }
            }, "borrower" );
            borrower.setDaemon( true );
            borrower.start();
            borrower.join( 20 * VALIDATION_MS );

            logger.info( format( "Created: {0}, destroyed: {1}, max open: {2}",
                    StallingConnection.opened.get(), StallingConnection.closed.get(), StallingConnection.maxOpen.get() ) );

            assertFalse( borrower.isAlive(), format(
                    "Acquisition should not retry the validation forever. {0} physical connections created and discarded so far",
                    StallingConnection.opened.get() ) );
            assertFalse( acquired.get(), "No connection should be handed out when validation never succeeds" );
            assertNotNull( error.get(), "Acquisition should fail" );
            assertEquals( "Sorry, acquisition timeout!", error.get().getMessage(), "Acquisition should fail with the acquisition timeout" );
            assertTrue( StallingConnection.opened.get() <= MAX_SIZE, format(
                    "A bounded number of connections should be created. Created: {0}", StallingConnection.opened.get() ) );
        }
    }

    @Test
    @DisplayName( "validation that fails before the acquisition timeout is retried" )
    void borrowValidationRetriedTest() throws Exception {
        int MAX_SIZE = 10, ACQUISITION_MS = 2000, BAD_CONNECTIONS = 3;

        StallingConnection.reset();
        StallingConnection.failValidations.set( BAD_CONNECTIONS ); // stale sessions, discarded without delay

        AgroalDataSourceConfigurationSupplier configurationSupplier = new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( 0 )
                        .minSize( 0 )
                        .maxSize( MAX_SIZE )
                        .validateOnBorrow( true )
                        .acquisitionTimeout( ofMillis( ACQUISITION_MS ) )
                        .connectionValidator( AgroalConnectionPoolConfiguration.ConnectionValidator.defaultValidator() )
                        .connectionFactoryConfiguration( cf -> cf.connectionProviderClass( StallingDataSource.class ) )
                );

        try ( AgroalDataSource dataSource = AgroalDataSource.from( configurationSupplier ) ) {
            try ( Connection connection = dataSource.getConnection() ) {
                assertNotNull( connection, "The acquisition should retry past the connections that fail validation" );
            }
            assertEquals( BAD_CONNECTIONS + 1, StallingConnection.opened.get(), "One connection should be created per failed validation, plus the good one" );
        }
    }

    @Test
    @DisplayName( "flush the pool when the validation failure threshold is reached" )
    void validationFailureFlushThresholdTest() throws Exception {
        int POOL_SIZE = 6, VALIDATION_MS = 300;

        assertEquals( 1, indexedConfiguration( POOL_SIZE, VALIDATION_MS ).get().connectionPoolConfiguration().validationFailureFlushThreshold(), "Default threshold" );

        // threshold 3: a single bad connection is removed, the rest of the pool is kept
        try ( AgroalDataSource dataSource = AgroalDataSource.from( indexedConfiguration( POOL_SIZE, VALIDATION_MS, 3 ) ) ) {
            assertTrue( waitFor( () -> dataSource.getMetrics().creationCount() == POOL_SIZE, VALIDATION_MS ), "All connections should be created" );
            IndexedConnection.failBelow.set( 1 ); // set before the first validation run

            assertTrue( waitFor( () -> dataSource.getMetrics().invalidCount() == 1, 5 * VALIDATION_MS ), "The bad connection should fail validation" );
            Thread.sleep( 3 * VALIDATION_MS ); // a few more validation runs
            assertEquals( 1, dataSource.getMetrics().invalidCount(), "Only the bad connection should be invalidated" );
            assertEquals( 0, dataSource.getMetrics().flushCount(), "A single failure should not flush the pool" );
            assertEquals( POOL_SIZE - 1, dataSource.getMetrics().availableCount(), "The other connections should still be in the pool" );
        }

        // threshold 3: all connections bad, three of them fail validation in the same run and the rest is flushed without validation
        try ( AgroalDataSource dataSource = AgroalDataSource.from( indexedConfiguration( POOL_SIZE, VALIDATION_MS, 3 ) ) ) {
            assertTrue( waitFor( () -> dataSource.getMetrics().creationCount() == POOL_SIZE, VALIDATION_MS ), "All connections should be created" );
            IndexedConnection.failBelow.set( POOL_SIZE ); // set before the first validation run

            assertTrue( waitFor( () -> dataSource.getMetrics().invalidCount() + dataSource.getMetrics().flushCount() == POOL_SIZE, 5 * VALIDATION_MS ), "All connections should be removed" );
            assertEquals( 3, dataSource.getMetrics().invalidCount(), "Three connections should fail validation" );
            assertEquals( POOL_SIZE - 3, dataSource.getMetrics().flushCount(), "The remaining connections should be flushed" );
            assertEquals( 0, dataSource.getMetrics().availableCount(), "No connection should be left in the pool" );
        }
    }

    @Test
    @DisplayName( "never flush the pool on failed validation when the threshold is 0" )
    void noFlushOnValidationFailureTest() throws Exception {
        int POOL_SIZE = 5, VALIDATION_MS = 300;

        try ( AgroalDataSource dataSource = AgroalDataSource.from( indexedConfiguration( POOL_SIZE, VALIDATION_MS, 0 ) ) ) {
            assertTrue( waitFor( () -> dataSource.getMetrics().creationCount() == POOL_SIZE, VALIDATION_MS ), "All connections should be created" );
            IndexedConnection.failBelow.set( POOL_SIZE ); // every connection is bad

            assertTrue( waitFor( () -> dataSource.getMetrics().invalidCount() == POOL_SIZE, 5 * VALIDATION_MS ), "All connections should fail validation individually" );
            assertEquals( 0, dataSource.getMetrics().flushCount(), "No connection should be flushed without validation" );
            assertEquals( 0, dataSource.getMetrics().availableCount(), "No connection should be left in the pool" );
        }
    }

    @Test
    @DisplayName( "validation failure threshold greater than max size" )
    void validationFailureFlushThresholdAboveMaxSizeTest() throws Exception {
        int POOL_SIZE = 5, VALIDATION_MS = 100;

        // rejected on configuration
        IllegalArgumentException e = assertThrows( IllegalArgumentException.class, () -> indexedConfiguration( POOL_SIZE, VALIDATION_MS, POOL_SIZE + 1 ).get() );
        assertEquals( "Validation failure flush threshold must not be greater than max size", e.getMessage() );

        // max size lowered at runtime: a warning is issued once
        AtomicInteger warnings = new AtomicInteger();
        AgroalDataSourceListener listener = new AgroalDataSourceListener() {
            @Override
            public void onWarning(String message) {
                if ( message.contains( "flush threshold" ) ) {
                    warnings.incrementAndGet();
                }
            }
        };
        try ( AgroalDataSource dataSource = AgroalDataSource.from( indexedConfiguration( POOL_SIZE, VALIDATION_MS, 3 ), listener ) ) {
            Thread.sleep( 3 * VALIDATION_MS );
            assertEquals( 0, warnings.get(), "No warning while the threshold can be reached" );

            dataSource.getConfiguration().connectionPoolConfiguration().setMaxSize( 2 );
            assertTrue( waitFor( () -> warnings.get() == 1, 5 * VALIDATION_MS ), "A warning should be issued when the threshold can no longer be reached" );
            Thread.sleep( 3 * VALIDATION_MS );
            assertEquals( 1, warnings.get(), "The warning should be issued once" );
        }
    }

    // a pool of IndexedConnection that is not refilled, so the connections removed by validation can be counted
    private static AgroalDataSourceConfigurationSupplier indexedConfiguration(int poolSize, int validationMs, int threshold) {
        return indexedConfiguration( poolSize, validationMs ).connectionPoolConfiguration( cp -> cp.validationFailureFlushThreshold( threshold ) );
    }

    private static AgroalDataSourceConfigurationSupplier indexedConfiguration(int poolSize, int validationMs) {
        IndexedConnection.reset();
        return new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( poolSize )
                        .maxSize( poolSize )
                        .minSize( 0 )
                        .validationTimeout( ofMillis( validationMs ) )
                        .connectionValidator( AgroalConnectionPoolConfiguration.ConnectionValidator.defaultValidator() )
                        .connectionFactoryConfiguration( cf -> cf.connectionProviderClass( IndexedDataSource.class ) )
                );
    }

    private static boolean waitFor(java.util.function.BooleanSupplier condition, long timeoutMs) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000;
        while ( !condition.getAsBoolean() ) {
            if ( System.nanoTime() > deadline ) {
                return false;
            }
            Thread.sleep( 10 );
        }
        return true;
    }

    // --- //

    public static class IndexedDataSource implements MockDataSource {

        @Override
        public Connection getConnection() throws SQLException {
            return new IndexedConnection();
        }
    }

    public static class IndexedConnection implements MockConnection {

        static final AtomicInteger created = new AtomicInteger(), failBelow = new AtomicInteger();

        private final int index = created.getAndIncrement();

        static void reset() {
            created.set( 0 );
            failBelow.set( 0 );
        }

        @Override
        public boolean isValid(int timeout) throws SQLException {
            return index >= failBelow.get(); // connections with an index below failBelow are bad
        }
    }

    public static class StallingDataSource implements MockDataSource {

        @Override
        public Connection getConnection() throws SQLException {
            return new StallingConnection();
        }
    }

    // a connection that takes its time to fail validation, like a database that accepts connections but does not answer the validation query
    public static class StallingConnection implements MockConnection {

        static final AtomicInteger validationDelayMs = new AtomicInteger(), failValidations = new AtomicInteger();
        static final AtomicInteger opened = new AtomicInteger(), closed = new AtomicInteger(), open = new AtomicInteger(), maxOpen = new AtomicInteger();

        private boolean closed_;

        static void reset() {
            validationDelayMs.set( 0 );
            failValidations.set( 0 );
            opened.set( 0 );
            closed.set( 0 );
            open.set( 0 );
            maxOpen.set( 0 );
        }

        StallingConnection() {
            opened.incrementAndGet();
            maxOpen.accumulateAndGet( open.incrementAndGet(), Math::max );
        }

        @Override
        public void close() throws SQLException {
            if ( !closed_ ) {
                closed_ = true;
                closed.incrementAndGet();
                open.decrementAndGet();
            }
        }

        @Override
        public boolean isClosed() throws SQLException {
            return closed_;
        }

        @Override
        public boolean isValid(int timeout) throws SQLException {
            if ( failValidations.get() <= 0 ) {
                return !closed_;
            }
            failValidations.decrementAndGet();
            try {
                Thread.sleep( validationDelayMs.get() );
            } catch ( InterruptedException e ) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    public static class CountingDataSource implements MockDataSource {

        @Override
        public Connection getConnection() throws SQLException {
            try {
                Thread.sleep( 5 ); // establishing a connection takes time
            } catch ( InterruptedException e ) {
                Thread.currentThread().interrupt();
            }
            return new CountingConnection();
        }
    }

    public static class CountingConnection implements MockConnection {

        static final AtomicBoolean failNextIdleValidation = new AtomicBoolean( false );
        static final AtomicInteger opened = new AtomicInteger(), closed = new AtomicInteger(), open = new AtomicInteger(), maxOpen = new AtomicInteger();

        private boolean closed_;

        static void reset() {
            failNextIdleValidation.set( false );
            opened.set( 0 );
            closed.set( 0 );
            open.set( 0 );
            maxOpen.set( 0 );
        }

        CountingConnection() {
            opened.incrementAndGet();
            maxOpen.accumulateAndGet( open.incrementAndGet(), Math::max );
        }

        @Override
        public void close() throws SQLException {
            if ( !closed_ ) {
                closed_ = true;
                closed.incrementAndGet();
                open.decrementAndGet();
            }
        }

        @Override
        public boolean isClosed() throws SQLException {
            return closed_;
        }

        @Override
        public boolean isValid(int timeout) throws SQLException {
            // idle validation runs on the housekeeping thread, borrow validation on the borrowing thread
            if ( Thread.currentThread().getName().startsWith( "agroal-" ) && failNextIdleValidation.compareAndSet( true, false ) ) {
                return false;
            }
            return !closed_;
        }
    }

    // --- //

    public static class ValidationThrowsConnection implements MockConnection {

        private boolean closed;

        @Override
        public void close() throws SQLException {
            closed = true;
        }

        @Override
        public boolean isClosed() throws SQLException {
            return closed;
        }

        @Override
        public String getSchema() throws SQLException {
            return "validation_only";
        }

        @Override
        public boolean isValid(int timeout) throws SQLException {
            logger.info( "Throwing exception on validation" );
            throw new SQLException( "Throwing on validation" );
        }
    }
}
