// Copyright (C) 2017 Red Hat, Inc. and individual contributors as indicated by the @author tags.
// You may not use this file except in compliance with the Apache License, Version 2.0.

package io.agroal.test.basic;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.AgroalDataSourceListener;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.test.MockConnection;
import io.agroal.test.MockDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import static io.agroal.test.AgroalTestGroup.FUNCTIONAL;
import static io.agroal.test.MockDriver.deregisterMockDriver;
import static io.agroal.test.MockDriver.registerMockDriver;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.logging.Logger.getLogger;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * AG-331 - {@code createAndPoolConnection()} checks that the pool is not closing before it calls the driver, and
 * never again afterwards. A creation that is still inside the driver while {@code close()} runs to completion
 * therefore publishes its handler into a pool that has already been drained, and nothing ever destroys the
 * physical connection.
 *
 * @author <a href="lbarreiro@redhat.com">Luis Barreiro</a>
 */
@Tag( FUNCTIONAL )
public class CloseRaceTests {

    static final Logger logger = getLogger( CloseRaceTests.class.getName() );

    @AfterEach
    void teardown() {
        deregisterMockDriver();
    }

    // --- //

    @Test
    @DisplayName( "a connection that finishes opening after close() is destroyed, not pooled" )
    void connectionCompletingAfterCloseIsDestroyed() throws Exception {
        GatedDriver driver = new GatedDriver();
        registerMockDriver( driver );

        Settled settled = new Settled();
        AgroalDataSource dataSource = AgroalDataSource.from( raceConfiguration(), settled );

        assertTrue( driver.awaitInDriver(), "Expected the initial creation to reach the driver" );
        logger.info( "The initial creation is inside the driver. Closing the pool." );

        dataSource.close();

        logger.info( "close() returned. Letting the driver return its connection." );
        driver.release();

        assertTrue( settled.await(), "Expected the in-flight creation to settle" );

        assertEquals( 1, driver.connectionsOpened(), "Expected exactly one physical connection to be opened" );
        assertEquals( 1, driver.connectionsClosed(), "Expected the late connection to be closed exactly once" );
        assertEquals( 0, dataSource.getMetrics().availableCount(), "Expected the closed pool to report no connection" );
    }

    @Test
    @DisplayName( "a connection that finishes opening before close() is destroyed exactly once" )
    void connectionCompletingBeforeCloseIsDestroyed() throws Exception {
        GatedDriver driver = new GatedDriver();
        registerMockDriver( driver );

        Settled settled = new Settled();
        AgroalDataSource dataSource = AgroalDataSource.from( raceConfiguration(), settled );

        assertTrue( driver.awaitInDriver(), "Expected the initial creation to reach the driver" );

        // the control ordering: the connection is pooled before close() is called
        driver.release();
        assertTrue( settled.await(), "Expected the connection to be pooled" );

        dataSource.close();

        assertEquals( 1, driver.connectionsOpened(), "Expected exactly one physical connection to be opened" );
        assertEquals( 1, driver.connectionsClosed(), "Expected the connection to be closed exactly once" );
        assertEquals( 0, dataSource.getMetrics().availableCount(), "Expected the closed pool to report no connection" );
    }

    @Test
    @DisplayName( "a connection that finishes opening after close() is destroyed with maxLifetime set" )
    void connectionCompletingAfterCloseIsDestroyedWithMaxLifetime() throws Exception {
        // with a non-zero maxLifetime the late creation schedules a FlushTask on an executor that is already shut
        // down. ScheduledThreadPoolExecutor rejects it and this pool's CallerRunsPolicy discards it silently
        // instead of throwing, so execution falls through to the publication and the leak is the same.
        GatedDriver driver = new GatedDriver();
        registerMockDriver( driver );

        Settled settled = new Settled();
        AgroalDataSource dataSource = AgroalDataSource.from( raceConfiguration( Duration.ofMinutes( 1 ) ), settled );

        assertTrue( driver.awaitInDriver(), "Expected the initial creation to reach the driver" );
        dataSource.close();
        driver.release();

        assertTrue( settled.await(), "Expected the in-flight creation to settle" );

        assertEquals( 1, driver.connectionsOpened(), "Expected exactly one physical connection to be opened" );
        assertEquals( 1, driver.connectionsClosed(), "Expected the late connection to be closed exactly once" );
        assertEquals( 0, dataSource.getMetrics().availableCount(), "Expected the closed pool to report no connection" );
    }

    // --- //

    private static AgroalDataSourceConfigurationSupplier raceConfiguration() {
        return raceConfiguration( Duration.ZERO );
    }

    private static AgroalDataSourceConfigurationSupplier raceConfiguration(Duration maxLifetime) {
        return new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( 1 )
                        .minSize( 1 )
                        .maxSize( 1 )
                        .maxLifetime( maxLifetime )
                        .acquisitionTimeout( Duration.ofSeconds( 1 ) )
                        .establishmentRetryAttempts( 0 )
                );
    }

    // Counts down once the in-flight creation has reached a conclusion, either way
    private static class Settled implements AgroalDataSourceListener {

        private final CountDownLatch latch = new CountDownLatch( 1 );

        boolean await() throws InterruptedException {
            return latch.await( 10, SECONDS );
        }

        @Override
        public void onConnectionPooled(Connection connection) {
            latch.countDown();
        }

        @Override
        public void onConnectionDestroy(Connection connection) {
            latch.countDown();
        }

        @Override
        public void onConnectionCreationFailure(SQLException se) {
            latch.countDown();
        }
    }

    /**
     * A driver whose {@code connect()} parks until the test releases it, modelling a connection attempt that is
     * already in progress. It deliberately tolerates the interrupt that {@code shutdownNow()} delivers, since a
     * driver call that has already started does not abandon its socket when the caller is interrupted.
     */
    private static class GatedDriver implements MockDriver {

        private final CountDownLatch inDriver = new CountDownLatch( 1 );
        private final CountDownLatch gate = new CountDownLatch( 1 );
        private final AtomicInteger opened = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();

        boolean awaitInDriver() throws InterruptedException {
            return inDriver.await( 10, SECONDS );
        }

        void release() {
            gate.countDown();
        }

        int connectionsOpened() {
            return opened.get();
        }

        int connectionsClosed() {
            return closed.get();
        }

        @Override
        public Connection connect(String url, Properties info) {
            inDriver.countDown();
            long deadline = System.nanoTime() + SECONDS.toNanos( 10 );
            for ( long remaining = deadline - System.nanoTime(); remaining > 0; remaining = deadline - System.nanoTime() ) {
                try {
                    if ( gate.await( remaining, java.util.concurrent.TimeUnit.NANOSECONDS ) ) {
                        break;
                    }
                } catch ( InterruptedException e ) {
                    // shutdownNow() interrupts the housekeeping thread: this connect is already in flight
                }
            }
            opened.incrementAndGet();
            return new CountingConnection( closed );
        }
    }

    @Test
    @DisplayName( "a connection removed on return after close() started is still destroyed" )
    void connectionRemovedOnReturnDuringCloseIsDestroyed() throws Exception {
        // close() shuts the housekeeping executor down before it drains the pool. A connection returned after that
        // point is removed from allConnections by returnConnectionHandler(), but the DestroyConnectionTask it then
        // submits is silently discarded by the executor's CallerRunsPolicy. close() must not treat that removal as
        // someone else taking ownership of the connection, or nothing ever closes it.
        CountingDriver driver = new CountingDriver();
        registerMockDriver( driver );

        DestroyGate gate = new DestroyGate();
        AgroalDataSource dataSource = AgroalDataSource.from( shrinkOnReturnConfiguration(), gate );

        // wait for the three initial connections to be pooled
        long deadline = System.nanoTime() + SECONDS.toNanos( 10 );
        while ( dataSource.getMetrics().availableCount() < 3 && System.nanoTime() - deadline < 0 ) {
            Thread.onSpinWait();
        }
        assertEquals( 3, dataSource.getMetrics().availableCount(), "Expected three pooled connections" );

        // the shared cache hands out the most recently created handler first, so the third acquisition holds the
        // oldest handler - the one close() reaches last, after the gate below has already released this thread
        Connection first = dataSource.getConnection();
        Connection second = dataSource.getConnection();
        Connection held = dataSource.getConnection();
        first.close();
        second.close();

        // shrink the pool so that returning the held connection goes down returnConnectionHandler()'s resize path,
        // which is what removes the handler from allConnections and submits the discarded destroy
        dataSource.getConfiguration().connectionPoolConfiguration().setMaxSize( 1 );

        Thread closer = new Thread( dataSource::close, "closer" );
        closer.start();

        assertTrue( gate.awaitFirstDestroy(), "Expected close() to start destroying connections" );
        held.close(); // returned while close() is in flight, with the executor already shut down
        gate.releaseClose();

        closer.join( SECONDS.toMillis( 10 ) );
        assertFalse( closer.isAlive(), "Expected close() to complete" );

        assertEquals( 3, driver.connectionsOpened(), "Expected exactly three physical connections to be opened" );
        assertEquals( 3, driver.connectionsClosed(), "Expected every physical connection to be closed exactly once" );
    }

    // --- //

    private static AgroalDataSourceConfigurationSupplier shrinkOnReturnConfiguration() {
        return new AgroalDataSourceConfigurationSupplier()
                .metricsEnabled()
                .connectionPoolConfiguration( cp -> cp
                        .initialSize( 3 )
                        .minSize( 0 )
                        .maxSize( 3 )
                        .acquisitionTimeout( Duration.ofSeconds( 5 ) )
                        .establishmentRetryAttempts( 0 )
                );
    }

    // Holds the closing thread inside its first connection destruction, so that the test can return a connection
    // into a pool that is already closing
    private static class DestroyGate implements AgroalDataSourceListener {

        private final CountDownLatch firstDestroy = new CountDownLatch( 1 );
        private final CountDownLatch proceed = new CountDownLatch( 1 );
        private final AtomicInteger destroys = new AtomicInteger();

        boolean awaitFirstDestroy() throws InterruptedException {
            return firstDestroy.await( 10, SECONDS );
        }

        void releaseClose() {
            proceed.countDown();
        }

        @Override
        public void beforeConnectionDestroy(Connection connection) {
            if ( destroys.incrementAndGet() == 1 ) {
                firstDestroy.countDown();
                try {
                    proceed.await( 10, SECONDS );
                } catch ( InterruptedException e ) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    private static class CountingDriver implements MockDriver {

        private final AtomicInteger opened = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();

        int connectionsOpened() {
            return opened.get();
        }

        int connectionsClosed() {
            return closed.get();
        }

        @Override
        public Connection connect(String url, Properties info) {
            opened.incrementAndGet();
            return new CountingConnection( closed );
        }
    }

    private static class CountingConnection implements MockConnection {

        private final AtomicInteger closed;

        CountingConnection(AtomicInteger closed) {
            this.closed = closed;
        }

        @Override
        public void close() {
            closed.incrementAndGet();
        }
    }
}
