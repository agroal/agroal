// Copyright (C) 2017 Red Hat, Inc. and individual contributors as indicated by the @author tags.
// You may not use this file except in compliance with the Apache License, Version 2.0.

package io.agroal.pool;

import io.agroal.api.AgroalDataSource;
import io.agroal.api.AgroalDataSourceListener;
import io.agroal.api.AgroalPoolInterceptor;
import io.agroal.api.cache.ConnectionCache;
import io.agroal.api.configuration.AgroalConnectionPoolConfiguration;
import io.agroal.api.transaction.TransactionIntegration;
import io.agroal.pool.MetricsRepository.EmptyMetricsRepository;
import io.agroal.pool.util.PriorityScheduledExecutor;
import io.agroal.pool.util.StampedCopyOnWriteArrayList;
import io.agroal.pool.util.VirtualThreadUtil;
import io.agroal.pool.util.XAConnectionAdaptor;

import javax.sql.XAConnection;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.TransferQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

import static io.agroal.api.AgroalDataSource.FlushMode.GRACEFUL;
import static io.agroal.api.AgroalDataSource.FlushMode.LEAK;
import static io.agroal.api.configuration.AgroalConnectionPoolConfiguration.MultipleAcquisitionAction.LENIENT;
import static io.agroal.pool.util.InterceptorHelper.fireOnConnectionAcquiredInterceptor;
import static io.agroal.pool.util.InterceptorHelper.fireOnConnectionCreateInterceptor;
import static io.agroal.pool.util.InterceptorHelper.fireOnConnectionDestroyInterceptor;
import static io.agroal.pool.util.InterceptorHelper.fireOnConnectionReturnInterceptor;
import static io.agroal.pool.util.ListenerHelper.fireBeforeConnectionAcquire;
import static io.agroal.pool.util.ListenerHelper.fireBeforeConnectionCreation;
import static io.agroal.pool.util.ListenerHelper.fireBeforeConnectionDestroy;
import static io.agroal.pool.util.ListenerHelper.fireBeforeConnectionFlush;
import static io.agroal.pool.util.ListenerHelper.fireBeforeConnectionLeak;
import static io.agroal.pool.util.ListenerHelper.fireBeforeConnectionReap;
import static io.agroal.pool.util.ListenerHelper.fireBeforeConnectionReturn;
import static io.agroal.pool.util.ListenerHelper.fireBeforeConnectionValidation;
import static io.agroal.pool.util.ListenerHelper.fireBeforePoolBlock;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionAcquired;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionCreation;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionCreationFailure;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionDestroy;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionFlush;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionInvalid;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionLeak;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionPooled;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionReap;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionReturn;
import static io.agroal.pool.util.ListenerHelper.fireOnConnectionValid;
import static io.agroal.pool.util.ListenerHelper.fireOnInfo;
import static io.agroal.pool.util.ListenerHelper.fireOnPoolInterceptor;
import static io.agroal.pool.util.ListenerHelper.fireOnWarning;
import static java.lang.Long.MAX_VALUE;
import static java.lang.System.nanoTime;
import static java.lang.Thread.currentThread;
import static java.util.Collections.unmodifiableList;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.toList;

/**
 * @author <a href="lbarreiro@redhat.com">Luis Barreiro</a>
 */
public final class ConnectionPool implements Pool {

    static {
        try {
            TRANSFER_POISON = new ConnectionHandler( new XAConnectionAdaptor( null ), null, 0 , 0 );
            TRANSFER_RETRY = new ConnectionHandler( new XAConnectionAdaptor( null ), null, 0 , 0 );
        } catch ( SQLException e ) {
            throw new RuntimeException( e );
        }
    }

    private static final AtomicInteger HOUSEKEEP_COUNT = new AtomicInteger();
    private static final ConnectionHandler TRANSFER_POISON; // Dummy object to unblock waiting threads, for example on close()
    private static final ConnectionHandler TRANSFER_RETRY; // Dummy object to unblock waiting threads so that they re-attempt to create a connection
    private static final long ONE_SECOND = SECONDS.toNanos( 1 );

    private final AgroalConnectionPoolConfiguration configuration;
    private final AgroalDataSourceListener[] listeners;

    private final StampedCopyOnWriteArrayList<ConnectionHandler> allConnections;
    private final AtomicLong createConnectionPermits = new AtomicLong(); // track allConnections.size() in the high bits and permits on low bits
    private final TransferQueue<ConnectionHandler> handlerTransferQueue = new LinkedTransferQueue<>();

    private final ConnectionFactory connectionFactory;
    private final PriorityScheduledExecutor housekeepingExecutor;
    private final TransactionIntegration transactionIntegration;

    private final boolean borrowValidationEnabled;
    private final boolean idleValidationEnabled;
    private final boolean borrowWindowEnabled;
    private final long borrowWindowNanos;
    private final boolean leakEnabled;
    private final boolean validationEnabled;
    private final boolean reapEnabled;
    private final boolean recoveryEnabled;
    private final boolean requestBoundariesEnabled;

    private final LongAccumulator maxUsed = new LongAccumulator( Math::max, Long.MIN_VALUE );
    private final LongAdder activeCount = new LongAdder();

    // AG-302: incremented when an idle validation fails, as that usually means that every connection in the pool is
    // stale (e.g. the database failed over without closing the TCP connections). Connections created in a previous
    // generation are discarded on borrow instead of validated one by one; connections created afterwards are trusted.
    // That bounds the amount of connections discarded and recreated to the size of the stale pool.
    private final AtomicLong poolGeneration = new AtomicLong();

    // AG-330: deadline until which every connection is validated on borrow, set whenever a connection is found to be
    // unusable. A connection closed by the peer while it was checked out (e.g. a proxy draining its clients at the end
    // of each transaction) cannot be detected without a round trip, and the pool has no reason to make one: the
    // connection was in use a moment ago, so it is not idle. Validating on borrow catches it, but paying a round trip
    // on every acquisition for the whole life of the pool is what idleValidationTimeout exists to avoid. So the cost is
    // paid only while something is known to be wrong, and the connections that are still healthy are kept, unlike the
    // pool flush of validationFailureFlushThreshold. Compared through nanoTime() differences, for the wrap-around.
    private volatile long borrowWindowDeadline;

    private MetricsRepository metricsRepository;
    private ConnectionCache localCache;
    private List<AgroalPoolInterceptor> interceptors;

    public ConnectionPool(AgroalConnectionPoolConfiguration configuration, AgroalDataSourceListener... listeners) {
        this.configuration = configuration;
        this.listeners = listeners;

        allConnections = new StampedCopyOnWriteArrayList<>( ConnectionHandler.class );
        localCache = configuration.connectionCache();

        connectionFactory = new ConnectionFactory( configuration.connectionFactoryConfiguration(), listeners );
        housekeepingExecutor = new PriorityScheduledExecutor( 1, "agroal-" + HOUSEKEEP_COUNT.incrementAndGet(), listeners );
        transactionIntegration = configuration.transactionIntegration();

        borrowValidationEnabled = configuration.validateOnBorrow();
        idleValidationEnabled = !configuration.validateOnBorrow() && !configuration.idleValidationTimeout().isZero();
        borrowWindowEnabled = !configuration.validateOnBorrow() && !configuration.validationFailureBorrowWindow().isZero();
        borrowWindowNanos = configuration.validationFailureBorrowWindow().toNanos();
        borrowWindowDeadline = nanoTime(); // already expired
        leakEnabled = !configuration.leakTimeout().isZero();
        validationEnabled = !configuration.validationTimeout().isZero();
        reapEnabled = !configuration.reapTimeout().isZero();
        recoveryEnabled = configuration.recoveryEnable();
        requestBoundariesEnabled = configuration.useConnectionRequestBoundaries();

        setPoolInterceptors(configuration.interceptors());
    }

    private TransactionIntegration.ResourceRecoveryFactory getResourceRecoveryFactory() {
        return connectionFactory.hasRecoveryCredentials() || !configuration.connectionFactoryConfiguration().poolRecovery() ? connectionFactory : this;
    }

    public void init() {
        if ( configuration.acquisitionTimeout().compareTo( configuration.connectionFactoryConfiguration().loginTimeout() ) < 0 ) {
            fireOnWarning( listeners, "Login timeout should be smaller than acquisition timeout" );
        }

        if ( leakEnabled ) {
            housekeepingExecutor.schedule( new LeakTask(), configuration.leakTimeout().toNanos(), NANOSECONDS );
        }
        if ( validationEnabled ) {
            housekeepingExecutor.schedule( new ValidationTask(), configuration.validationTimeout().toNanos(), NANOSECONDS );
        }
        if ( reapEnabled ) {
            housekeepingExecutor.schedule( new ReapTask(), configuration.reapTimeout().toNanos(), NANOSECONDS );
        }
        if ( recoveryEnabled ) {
            transactionIntegration.addResourceRecoveryFactory( getResourceRecoveryFactory() );
        }

        // fill to the initial size
        if ( configuration.initialSize() < configuration.minSize() ) {
            fireOnInfo( listeners, "Initial size smaller than min. Connections will be created when necessary" );
        } else if ( configuration.initialSize() > configuration.maxSize() ) {
            fireOnInfo( listeners, "Initial size bigger than max. Connections will be destroyed as soon as they return to the pool" );
        }
        fill( configuration.initialSize() );
    }

    public AgroalConnectionPoolConfiguration getConfiguration() {
        return configuration;
    }

    public int defaultJdbcIsolationLevel() {
        return connectionFactory.defaultJdbcIsolationLevel();
    }

    public AgroalDataSourceListener[] getListeners() {
        return listeners;
    }

    public List<AgroalPoolInterceptor> getPoolInterceptors() {
        return unmodifiableList( interceptors );
    }

    public void setPoolInterceptors(Collection<? extends AgroalPoolInterceptor> list) {
        if ( list.stream().anyMatch( i -> i.getPriority() < 0 ) ) {
            throw new IllegalArgumentException( "Negative priority values on AgroalPoolInterceptor are reserved." );
        }
        if ( list.isEmpty() && ( interceptors == null || interceptors.isEmpty() ) ) {
            return;
        }
        interceptors = list.stream().sorted( AgroalPoolInterceptor.DEFAULT_COMPARATOR ).collect( toList() );
        interceptors.forEach( interceptor -> fireOnPoolInterceptor( listeners, interceptor ) );
    }

    public void flushPool(AgroalDataSource.FlushMode mode) {
        if ( mode == LEAK && !leakEnabled ) {
            fireOnWarning( listeners, "Flushing leak connections with no specified leak timeout." );
            return;
        }
        housekeepingExecutor.execute( new FlushTask( mode ) );
    }

    @Override
    public void close() {
        if ( recoveryEnabled ) {
            transactionIntegration.removeResourceRecoveryFactory( getResourceRecoveryFactory() );
        }

        for ( Runnable task : housekeepingExecutor.shutdownNow() ) {
            if ( task instanceof DestroyConnectionTask ) {
                task.run();
            }
        }

        // AG-331 - destruction here is unconditional: a handler in the snapshot is destroyed whether or not it is
        // still in allConnections. Every other remover (see returnConnectionHandler and FlushTask) takes the handler
        // out of the list before it submits the DestroyConnectionTask, and once this executor is shut down that
        // submission is rejected -- silently dropped by CallerRunsPolicy, or thrown back from executeNow -- so a
        // handler missing from the list is no evidence that anyone closed its connection.
        // A creation that publishes after the snapshot is taken is not destroyed here, and clear() below does not
        // strand it either: the thread that created it retires it on its own (see createAndPoolConnection).
        for ( ConnectionHandler handler : allConnections ) {
            handler.setFlushOnly();
            new DestroyConnectionTask( handler ).run();
        }
        allConnections.clear();
        activeCount.reset();

        while ( handlerTransferQueue.tryTransfer( TRANSFER_POISON ) ) ; // Unblock waiting threads with CancellationException
    }

    // --- //

    @Override
    public boolean isRecoverable() {
        return connectionFactory.isRecoverable();
    }

    @Override
    public XAConnection getRecoveryConnection() throws SQLException {
        long stamp = beforeAcquire();
        checkMultipleAcquisition();
        ConnectionHandler checkedOutHandler = null;

        long deadline = acquisitionDeadline();
        try {
            do {
                checkedOutHandler = (ConnectionHandler) localCache.get();
                if ( checkedOutHandler == null ) {
                    checkAcquisitionDeadline( deadline );
                    checkedOutHandler = handlerFromSharedCache( deadline );
                }
            } while ( !acquisitionValidation( checkedOutHandler ) );

            if ( metricsRepository.collectPoolMetrics() ) {
                activeCount.increment();
            }
            fireOnConnectionAcquiredInterceptor( interceptors, checkedOutHandler );
            afterAcquire( stamp, checkedOutHandler, false );
            return checkedOutHandler.xaConnectionWrapper();
        } catch ( Throwable t ) {
            if ( checkedOutHandler != null ) {
                releaseAcquired( checkedOutHandler );
            }
            throw t;
        }
    }

    // --- //

    private long beforeAcquire() throws SQLException {
        fireBeforeConnectionAcquire( listeners );
        if ( housekeepingExecutor.isShutdown() ) {
            throw new SQLException( "This pool is closed and does not handle any more connections!" );
        }
        return metricsRepository.beforeConnectionAcquire();
    }

    private void checkMultipleAcquisition() throws SQLException {
        if ( configuration.multipleAcquisition() != LENIENT ) {
            for ( ConnectionHandler handler : allConnections ) {
                if ( handler.getHoldingThread() == currentThread() ) {
                    switch ( configuration.multipleAcquisition() ) {
                        case STRICT:
                            throw new SQLException( "Acquisition of multiple connections by the same Thread." );
                        case WARN:
                            fireOnWarning( listeners, "Acquisition of multiple connections by the same Thread. This can lead to pool exhaustion and eventually a deadlock!" );
                        case LENIENT:
                        default:
                            // no action
                    }
                    break;
                }
            }
        }
    }

    @Override
    public Connection getConnection() throws SQLException {
        return internalGetConnection( false );
    }

    @Override
    public Connection getReadOnlyConnection() throws SQLException {
        return internalGetConnection( true );
    }

    private Connection internalGetConnection(boolean readOnly) throws SQLException {
        long stamp = beforeAcquire();

        ConnectionHandler checkedOutHandler = handlerFromTransaction();
        if ( checkedOutHandler != null ) {
            // AG-140 - If associate throws here is fine, it's assumed the synchronization that returns the connection has been registered
            transactionIntegration.associate( checkedOutHandler, checkedOutHandler.getXaResource() );
            afterAcquire( stamp, checkedOutHandler, true );
            if ( readOnly && !checkedOutHandler.rawConnection().isReadOnly() ) {
                throw new SQLException( "Attempted to modify read-only state while enlisted in transaction" );
            }
            return checkedOutHandler.connectionWrapper();
        }
        checkMultipleAcquisition();

        long deadline = acquisitionDeadline();
        try {
            do {
                checkedOutHandler = (ConnectionHandler) localCache.get();
                if ( checkedOutHandler == null ) {
                    checkAcquisitionDeadline( deadline );
                    checkedOutHandler = handlerFromSharedCache( deadline );
                }
            } while ( !acquisitionValidation( checkedOutHandler ) );
            transactionIntegration.associate( checkedOutHandler, checkedOutHandler.getXaResource() );

            if ( metricsRepository.collectPoolMetrics() ) {
                activeCount.increment();
            }
            fireOnConnectionAcquiredInterceptor( interceptors, checkedOutHandler );
            afterAcquire( stamp, checkedOutHandler, true );
            if ( readOnly ) {
                checkedOutHandler.setDirtyAttribute( ConnectionHandler.DirtyAttribute.READ_ONLY );
                checkedOutHandler.rawConnection().setReadOnly( true );
            }
            return checkedOutHandler.connectionWrapper();
        } catch ( Throwable t ) {
            if ( checkedOutHandler != null ) {
                // AG-140 - Return the connection to the pool to prevent leak
                releaseAcquired( checkedOutHandler );
            }
            throw t;
        }
    }

    private ConnectionHandler handlerFromTransaction() throws SQLException {
        return (ConnectionHandler) transactionIntegration.getTransactionAware();
    }

    private long acquisitionDeadline() {
        return configuration.acquisitionTimeout().isZero() ? MAX_VALUE : nanoTime() + configuration.acquisitionTimeout().toNanos();
    }

    /**
     * AG-334 - A failed validation on acquisition removes the connection from the pool and the acquisition is retried
     * with another one. That retry has to be bounded by the acquisition timeout: a database that accepts connections
     * but does not answer the validation query makes every attempt fail the same way, and the caller would block
     * forever, creating and discarding one connection per round. Checked before a connection is taken from the shared
     * cache, so an available connection is still handed out rather than the timeout thrown.
     */
    private void checkAcquisitionDeadline(long deadline) throws SQLException {
        if ( deadline != MAX_VALUE && nanoTime() - deadline >= 0 ) {
            throw new SQLException( "Sorry, acquisition timeout!" );
        }
    }

    private ConnectionHandler handlerFromSharedCache(long deadline) throws SQLException {
        long acquisitionTimeout = deadline == MAX_VALUE ? MAX_VALUE : Long.max( 0, deadline - nanoTime() );
        boolean collaborate = !VirtualThreadUtil.isVirtualThread();
        int retries = configuration.establishmentRetryAttempts();
        try {
            for ( int i = 0; ; i++ ) {
                if ( i == 0 && handlerTransferQueue.hasWaitingConsumer() ) { // On the first iteration, block right away if there are other threads already blocked
                    // There is a race condition here (if a thread was blocked but by the time poll is executed a transfer allready took place)
                    // Because of that do not block for the whole remaining duration. Do it for at most a second and then move on to perform a scan
                    ConnectionHandler handler = waitAvailableHandler( Long.min( ONE_SECOND, acquisitionTimeout * 9 / 10 ), false );
                    if ( handler != null && handler.acquire() ) {
                        return handler;
                    }
                }
                for ( ConnectionHandler handler : allConnections ) { // Try to find an available connection in the pool
                    if ( handler.acquire() ) {
                        if ( allConnections.size() < configuration.minSize() && acquireCreateConnectionPermit( configuration.minSize() ) ) {
                            housekeepingExecutor.executeNow( () -> createAndPoolConnection() ); // Got a connection but create one (a single one) in the backgroud
                        }
                        return handler;
                    }
                }
                if ( allConnections.size() < configuration.maxSize() ) { // If no connection is available and there is room, create one
                    try {
                        if ( acquireCreateConnectionPermit( configuration.maxSize() ) ) {
                            fireBeforePoolBlock( listeners, deadline - nanoTime() );
                            ConnectionHandler handler = null;
                            if ( collaborate ) {
                                handler = createAndPoolConnection();
                            } else {
                                // Connection created in the background thread (only wait until acquisitionTimout)
                                handler = housekeepingExecutor.executeNow( () -> createAndPoolConnection() ).get( deadline - nanoTime(), NANOSECONDS );
                            }
                            if ( handler != null && handler.acquire() ) {
                                return handler;
                            }
                        } else {
                            // AG-320 - There is room in the pool but no permit to create a connection, meaning other threads are creating connections already.
                            // Wait for one of those to complete instead of spinning. Creation may fail, so do not wait for the whole remaining duration.
                            long remaining = deadline == MAX_VALUE ? MAX_VALUE : deadline - nanoTime();
                            if ( remaining <= 0 ) {
                                throw new TimeoutException( "Acquisition timeout while waiting for connection being created" );
                            }
                            ConnectionHandler handler = waitAvailableHandler( Long.min( ONE_SECOND, remaining ), false );
                            if ( handler != null && handler.acquire() ) {
                                return handler;
                            }
                        }
                    } catch ( RuntimeException | TimeoutException | Error e ) {
                        throw e;
                    } catch ( Exception e ) {
                        long timeout = deadline - nanoTime();
                        if ( --retries < 0 || timeout <= 0 ) {
                            throw e instanceof SQLException sqle ? sqle : new SQLException( "Failed to create connection after " + retries + " retries", e );
                        } else {
                            // AG-274: connection failed but the acquisitionTimeout has not expired. fire message and retry
                            fireOnInfo( listeners, "Retrying establishment of connection after " + e.getClass().getName() );

                            // if is not possible to wait the full retry interval, give 100 ms for connection establishment
                            ConnectionHandler handler = waitAvailableHandler( Long.min( configuration.establishmentRetryInterval().toNanos(), timeout - ONE_SECOND / 10 ), false );
                            if ( handler != null && handler.acquire() ) {
                                return handler;
                            }
                        }
                    }
                } else { // Wait until a connection is released
                    // AG-328 - tryTransfer() only hands a handler to a consumer already blocked in poll(), so a
                    // connection returned between the scan above and the poll below is not signalled to this thread.
                    // Do not block for the whole remaining duration: wait for at most a second and scan again.
                    long remaining = deadline == MAX_VALUE ? MAX_VALUE : deadline - nanoTime();
                    if ( remaining <= 0 ) {
                        throw new TimeoutException( "Acquisition timeout while waiting for connection" );
                    }
                    ConnectionHandler handler = waitAvailableHandler( Long.min( ONE_SECOND, remaining ), false );
                    if ( handler != null && handler.acquire() ) {
                        return handler;
                    }
                }
            }
        } catch ( InterruptedException e ) {
            currentThread().interrupt();
            throw new SQLException( "Interrupted while acquiring" );
        } catch ( RejectedExecutionException | CancellationException e ) {
            throw new SQLException( "Can't create new connection as the pool is shutting down", e );
        } catch ( TimeoutException e ) {
            // AG-201: Last effort. Connections may have returned to the pool while waiting.
            for ( ConnectionHandler handler : allConnections ) {
                if ( handler.acquire() ) {
                    return handler;
                }
            }
            throw new SQLException( "Sorry, acquisition timeout!" );
        }
    }

    private ConnectionHandler waitAvailableHandler(long timeout, boolean strict) throws InterruptedException, TimeoutException {
        fireBeforePoolBlock( listeners, timeout );
        ConnectionHandler handler = handlerTransferQueue.poll( timeout, NANOSECONDS );
        if ( handler == TRANSFER_POISON ) {
            throw new CancellationException();
        } else if ( handler == TRANSFER_RETRY ) {
            return null; // AG-320 - a permit to create a connection became available, caller should re-attempt
        } else if ( strict && handler == null ) {
            throw new TimeoutException( "Acquisition timeout while waiting for connection" );
        }
        return handler;
    }

    // Validation performed when a connection leaves the pool (foreground validation). borrowValidationEnabled and
    // idleValidationEnabled are mutually exclusive by construction, validateOnBorrow overriding any idle timeout.
    private boolean acquisitionValidation(ConnectionHandler handler) {
        if ( borrowValidationEnabled ) {
            return borrowValidation( handler );
        }
        if ( insideBorrowWindow() ) {
            // AG-330 - a failure found by a validation this window itself caused does not extend the window. A node
            // that still accepts connections but answers every validation with an error would otherwise keep the
            // window armed from its own failures and never let the acquisition loop out of it.
            return validateOnAcquisition( handler, false );
        }
        if ( idleValidationEnabled ) {
            return idleValidation( handler );
        }
        return true;
    }

    // AG-330 - a connection was found to be unusable: for a bounded window validate every connection on borrow, so that
    // the connections killed while they were checked out are caught instead of being handed out, and so that only the
    // dead ones are replaced. Each occurrence extends the window, except the validations the window itself drives:
    // those are suppressed in acquisitionValidation(), so that the window cannot keep itself open indefinitely.
    // The window is pool-wide, so the handler is not consulted: it is reported to keep the signal traceable and to
    // leave room for narrowing the window to the connections that plausibly share the failure.
    @Override
    public void failConnectionHandler(ConnectionHandler handler) {
        if ( borrowWindowEnabled ) {
            borrowWindowDeadline = nanoTime() + borrowWindowNanos;
        }
    }

    private boolean insideBorrowWindow() {
        return borrowWindowEnabled && nanoTime() - borrowWindowDeadline < 0;
    }

    private boolean idleValidation(ConnectionHandler handler) {
        if ( handler.getGeneration() >= poolGeneration.get() && !handler.isIdle( configuration.idleValidationTimeout() ) ) {
            return true;
        }
        return borrowValidation( handler );
    }

    private boolean borrowValidation(ConnectionHandler handler) {
        return validateOnAcquisition( handler, true );
    }

    // reportFailure tells whether a failed validation counts as a fresh signal that something is wrong with the
    // database, opening or extending the borrow window. See acquisitionValidation().
    private boolean validateOnAcquisition(ConnectionHandler handler, boolean reportFailure) {
        if ( handler.getGeneration() < poolGeneration.get() ) {
            // connection from a stale pool: discard it without validation (a FlushTask that got to it first fired the event already)
            if ( handler.tryFlushFromActive() ) {
                fireBeforeConnectionFlush( listeners, handler );
            }
        } else if ( handler.tryValidationFromActive() ) {
            return performValidation( handler, false, reportFailure );
        }
        // the handler is on FLUSH state: discarded above, or flushed by a concurrent FlushTask between acquisition and validation
        // (ALL and LEAK also remove it, hence the idempotent removal). It is not handed to the application and therefore never
        // returned, so it is removed here
        if ( !handler.isAcquirable() ) {
            removeFlushed( handler );
        }
        return false;
    }

    // Gives back a handler that was acquired but is not handed to the application
    private void releaseAcquired(ConnectionHandler handler) {
        if ( !handler.release() && !handler.isAcquirable() ) {
            // flushed in the meantime: it would never be returned, so it is removed here
            removeFlushed( handler );
        }
    }

    // Removes a handler on FLUSH state that is not going to be returned, reporting it as flushed
    // No-op if a FlushTask (ALL / LEAK) already removed it, in which case it was reported there
    private void removeFlushed(ConnectionHandler handler) {
        if ( removeFromPool( handler ) ) {
            metricsRepository.afterConnectionFlush();
            fireOnConnectionFlush( listeners, handler );
        }
    }

    // handler must be in VALIDATION state
    private boolean performValidation(ConnectionHandler handler, boolean idle) {
        return performValidation( handler, idle, true );
    }

    // handler must be in VALIDATION state
    private boolean performValidation(ConnectionHandler handler, boolean idle, boolean reportFailure) {
        fireBeforeConnectionValidation( listeners, handler );
        if ( handler.isValid() && ( idle ? handler.passValidationToIdle() : handler.passValidationToActive() ) ) {
            fireOnConnectionValid( listeners, handler );
            if ( idle ) {
                handlerTransferQueue.tryTransfer( handler );
            }
            return true;
        } else {
            handler.failValidation();
            if ( reportFailure ) {
                failConnectionHandler( handler ); // AG-330
            }
            if ( removeFromPool( handler ) ) {
                metricsRepository.afterConnectionInvalid();
                fireOnConnectionInvalid( listeners, handler );
            }
            return false;
        }
    }

    private void afterAcquire(long metricsStamp, ConnectionHandler checkedOutHandler, boolean verifyEnlistment) throws SQLException {
        metricsRepository.afterConnectionAcquire( metricsStamp );
        fireOnConnectionAcquired( listeners, checkedOutHandler );

        // JDBC 4.3 Request Boundaries: signal the driver that a request begins as the connection leaves the pool
        if ( requestBoundariesEnabled ) {
            checkedOutHandler.beginRequest();
        }

        if ( verifyEnlistment && !checkedOutHandler.isEnlisted() ) {
            switch ( configuration.transactionRequirement() ) {
                case STRICT:
                    returnConnectionHandler( checkedOutHandler );
                    throw new SQLException( "Connection acquired without transaction." );
                case WARN:
                    fireOnWarning( listeners, new SQLException( "Connection acquired without transaction." ) );
                case OFF: // do nothing
                default:
            }
        }
        if ( leakEnabled || reapEnabled ) {
            checkedOutHandler.touch();
        }
        if ( leakEnabled || configuration.multipleAcquisition() != LENIENT ) {
            if ( checkedOutHandler.getHoldingThread() != null && checkedOutHandler.getHoldingThread() != currentThread() ) {
                Throwable warn = new Throwable( "Shared connection between threads '" + checkedOutHandler.getHoldingThread().getName() + "' and '" + currentThread().getName() + "'" );
                warn.setStackTrace( checkedOutHandler.getHoldingThread().getStackTrace() );
                fireOnWarning( listeners, warn );
            }
            checkedOutHandler.setHoldingThread( currentThread() );
            if ( configuration.enhancedLeakReport() ) {
                checkedOutHandler.setAcquisitionStackTrace( currentThread().getStackTrace() );
            }
        }
    }

    // --- //

    public void returnConnectionHandler(ConnectionHandler handler) throws SQLException {
        fireBeforeConnectionReturn( listeners, handler );
        if ( leakEnabled ) {
            handler.setHoldingThread( null );
            if ( configuration.enhancedLeakReport() ) {
                handler.setAcquisitionStackTrace( null );
            }
        }
        if ( idleValidationEnabled || reapEnabled ) {
            handler.touch();
        }
        try {
            if ( !transactionIntegration.disassociate( handler ) ) {
                return;
            }
        } catch ( Throwable ignored ) {
        }

        if ( metricsRepository.collectPoolMetrics() ) {
            activeCount.decrement();
        }

        // resize on change of max-size, or flush on close
        int currentSize = allConnections.size();
        if ( ( currentSize > configuration.maxSize() && currentSize > configuration.minSize() ) || configuration.flushOnClose() ) {
            handler.setFlushOnly();
            if ( removeFromPool( handler ) ) {
                metricsRepository.afterConnectionReap();
                fireOnConnectionReap( listeners, handler );
            }
            return;
        }

        // AG-333 - discard a transaction the application left open, before the driver is told the request ended
        // and before resetConnection() restores auto-commit, which would commit that very transaction
        try {
            handler.rollbackActiveTransaction();
        } catch ( SQLException sqlException ) {
            // AG-330 - rollbackActiveTransaction() flushes the handler unconditionally, so this connection is being
            // discarded: the same "found to be unusable" signal as the failed reset below. A peer that drained the
            // connection at the end of its transaction fails this rollback when the application managed it itself.
            failConnectionHandler( handler );
            fireOnWarning( listeners, sqlException );
        }
        // JDBC 4.3 Request Boundaries: signal the driver that the request ended before the connection is reset for reuse
        if ( requestBoundariesEnabled && handler.isAcquirable() ) { // a failed rollback above already flushed the handler
            try {
                handler.endRequest();
            } catch ( SQLException sqlException ) {
                // AG-330 - endRequest() is optional and a driver may throw from it. That must not skip the reset
                // below, which is what puts the connection's attributes back for the next user.
                fireOnWarning( listeners, sqlException );
            }
        }
        if ( handler.isAcquirable() ) { // a failed endRequest() may have flushed the handler through the ExceptionSorter
            try {
                handler.resetConnection();
            } catch ( SQLException sqlException ) {
                if ( !handler.isAcquirable() ) {
                    failConnectionHandler( handler ); // AG-330 - the reset disqualified this connection
                }
                fireOnWarning( listeners, sqlException );
            }
        }
        localCache.put( handler );
        fireOnConnectionReturnInterceptor( interceptors, handler );

        if ( handler.release() ) {
            // here the handler is already up for grabs
            handlerTransferQueue.tryTransfer( handler );
            metricsRepository.afterConnectionReturn();
            fireOnConnectionReturn( listeners, handler );
        } else {
            // handler failed to release implies that it is on FLUSH state
            removeFlushed( handler );
        }
    }

    // Idempotent: only the caller that actually removes the handler from the pool does the bookkeeping (permits, destroy)
    // Returns false if the handler was already removed by a concurrent caller
    private boolean removeFromPool(ConnectionHandler handler) {
        if ( !allConnections.remove( handler ) ) {
            return false;
        }
        if ( configuration.flushOnClose() ) {
            // AG-276 - Avoid connection overwhelming because destruction remain due to priority reason compared to creation
            housekeepingExecutor.executeNow( new DestroyConnectionTask( handler ) );
        }
        releaseAndFill( configuration.minSize() );
        if ( !configuration.flushOnClose() ) {
            housekeepingExecutor.execute( new DestroyConnectionTask( handler ) );
        }
        return true;
    }

    // --- Exposed statistics //

    @Override
    public void onMetricsEnabled(boolean metricsEnabled) {
        metricsRepository = metricsEnabled ? new DefaultMetricsRepository( this ) : new EmptyMetricsRepository();
    }

    public MetricsRepository getMetrics() {
        return metricsRepository;
    }

    public long activeCount() {
        return activeCount.sum();
    }

    public long heldCount() {
        int held = 0;
        for ( ConnectionHandler handler : allConnections ) {
            if ( handler.isHeldOverCommit() ) {
                held++;
            }
        }
        return held;
    }

    public long availableCount() {
        return allConnections.size() - activeCount.sum();
    }

    public long maxUsedCount() {
        return maxUsed.get();
    }

    public void resetMaxUsedCount() {
        maxUsed.reset();
    }

    public long awaitingCount() {
        return handlerTransferQueue.getWaitingConsumerCount();
    }

    // --- health check //

    @Override
    public boolean isHealthy(boolean newConnection) throws SQLException {
        ConnectionHandler healthHandler = null;
        if ( newConnection ) {
            do {
                if ( acquireCreateConnectionPermit( Integer.MAX_VALUE ) ) {
                    healthHandler = createAndPoolConnection();
                }
            } while ( healthHandler != null && !healthHandler.tryValidationFromIdle() );
        } else {
            healthHandler = handlerFromSharedCache( acquisitionDeadline() );
            healthHandler.tryValidationFromActive();
        }
        return performValidation( healthHandler, true );
    }

    // --- create //

    private boolean acquireCreateConnectionPermit(int targetSize) {
        long current;
        do {
            current = createConnectionPermits.get();
            if ( (int) ( current >>> Integer.SIZE ) + (int) current >= targetSize ) {
                return false;
            }
        } while ( !createConnectionPermits.compareAndSet( current, current + 1 ) ); // CAS looop increments the number of permits
        return true;
    }

    private void releaseAndFill(int targetSize) {
        long currrent = createConnectionPermits.addAndGet( 1L - ( 1L << Integer.SIZE ) ); // Move 1 from high bits (size) to low bits (permits)
        if ( (int) ( currrent >>> Integer.SIZE ) + (int) currrent <= targetSize ) {
            createAndPoolConnectionOnBackground();
        } else {
            createConnectionPermits.decrementAndGet();
        }
    }

    private ConnectionHandler createAndPoolConnection() throws SQLException { // Called with permit to crete connection immediately
        boolean decrementPermits = true;
        try {
            if ( housekeepingExecutor.isShutdown() ) { // Avoid create connection if pool is closing
                throw new SQLException( "This pool is closing!" );
            }
            fireBeforeConnectionCreation( listeners );
            long metricsStamp = metricsRepository.beforeConnectionCreation();

            // generation is read before connecting, so that a connection established while the pool turns stale is also discarded
            long generation = poolGeneration.get();
            XAConnection xaConnection = connectionFactory.createConnection();
            ConnectionHandler handler = new ConnectionHandler( xaConnection, this, connectionFactory.defaultJdbcIsolationLevel(), connectionFactory.defaultHoldability(), generation );
            metricsRepository.afterConnectionCreation( metricsStamp );

            if ( !configuration.maxLifetime().isZero() ) {
                handler.setMaxLifetimeTask( housekeepingExecutor.schedule( new FlushTask( GRACEFUL, handler ), configuration.maxLifetime().toNanos(), NANOSECONDS ) );
            }

            fireOnConnectionCreation( listeners, handler );
            fireOnConnectionCreateInterceptor( interceptors, handler );

            handler.markAvailable();
            allConnections.add( handler );

            // AG-331 - close() marks the executor shut down before it drains allConnections, so a creation that
            // publishes after that point owns the retirement of its own connection: close() has either already
            // passed this handler by, or will find it in the list. The isShutdown() check made before connecting
            // cannot cover this, as the pool can close while the driver call is in flight, and neither can a second
            // plain check, as close() can still complete between the check and the publication above.
            // tryFlushFromIdle() is the whole decision. It is a CAS from CHECKED_IN, so it fails for a handler that
            // a borrower has just acquired, and for one that close() has already flushed -- which is what keeps the
            // connection from being destroyed twice. Whether allConnections still holds the handler says nothing,
            // as close() may have cleared the list in the meantime; the remove() below is only to keep a handler
            // published after that clear() from staying in the list.
            if ( housekeepingExecutor.isShutdown() ) {
                if ( handler.tryFlushFromIdle() ) {
                    allConnections.remove( handler );
                    new DestroyConnectionTask( handler ).run();
                }
                throw new SQLException( "This pool is closing!" );
            }

            createConnectionPermits.addAndGet( ( 1L << Integer.SIZE ) - 1 ); // Move 1 from low bits (permits) to hig bits (size)
            decrementPermits = false;

            if ( metricsRepository.collectPoolMetrics() ) {
                maxUsed.accumulate( allConnections.size() );
            }
            fireOnConnectionPooled( listeners, handler );

            handlerTransferQueue.tryTransfer( handler );
            return handler;
        } catch ( SQLException e ) {
            fireOnConnectionCreationFailure( listeners, e );
            throw e;
        } catch ( Throwable t ) {
            fireOnConnectionCreationFailure( listeners, new SQLException( "Failed to create connection due to " + t.getClass().getSimpleName(), t ) );
            throw t;
        } finally {
            if ( decrementPermits ) {
                createConnectionPermits.decrementAndGet();
                handlerTransferQueue.tryTransfer( TRANSFER_RETRY ); // AG-320 - the permit is available again, wake up a thread waiting to create a connection
            }
        }
    }

    private void createAndPoolConnectionOnBackground() { // Called with permit to dispatch connection creation to housekeeping thread
        try {
            housekeepingExecutor.executeNow( () -> {
                try {
                    createAndPoolConnection();
                } catch ( SQLException e ) {
                    fireOnWarning( listeners, "Failed to create fill connection: " + e.getMessage() );
                }
            } );
        } catch ( Throwable t ) { // usualy RejectedExecutionException because pool is shutting down
            createConnectionPermits.decrementAndGet();
            return;
        }
    }

    private void fill(int targetSize) {
        long current, permits;
        do {
            current = createConnectionPermits.get();
            permits = targetSize - (int) ( current >>> Integer.SIZE ) - (int) current;
            if ( permits <= 0 ) {
                return;
            }
        } while ( !createConnectionPermits.compareAndSet( current, current + permits ) ); // CAS looop increases the number by permits

        for ( long i = permits; i > 0; i-- ) {
            createAndPoolConnectionOnBackground();
        }
    }

    // --- flush //

    private final class FlushTask implements Runnable {

        private final AgroalDataSource.FlushMode mode;
        private final ConnectionHandler handler;
        private final long generation; // only connections of an older generation are flushed

        @SuppressWarnings( "WeakerAccess" )
        FlushTask(AgroalDataSource.FlushMode mode) {
            this( mode, null, MAX_VALUE );
        }

        @SuppressWarnings( {"WeakerAccess", "SameParameterValue"} )
        FlushTask(AgroalDataSource.FlushMode mode, ConnectionHandler handler) {
            this( mode, handler, MAX_VALUE );
        }

        // flush the connections created before the pool turned stale, not their replacements
        @SuppressWarnings( {"WeakerAccess", "SameParameterValue"} )
        FlushTask(AgroalDataSource.FlushMode mode, long generation) {
            this( mode, null, generation );
        }

        private FlushTask(AgroalDataSource.FlushMode mode, ConnectionHandler handler, long generation) {
            this.mode = mode;
            this.handler = handler;
            this.generation = generation;
        }

        @Override
        public void run() {
            for ( ConnectionHandler ch : handler != null ? Collections.singleton( handler ) : allConnections ) {
                if ( ch.getGeneration() >= generation ) {
                    continue; // created after the pool turned stale
                }
                if ( mode != AgroalDataSource.FlushMode.ALL && !ch.isAcquirable() ) {
                    continue; // already flushed (listeners were notified then) or destroyed
                }
                fireBeforeConnectionFlush( listeners, ch );
                flush( mode, ch );
            }
            afterFlush( mode );
        }

        private void flush(AgroalDataSource.FlushMode mode, ConnectionHandler handler) {
            switch ( mode ) {
                case ALL:
                    handler.setFlushOnly();
                    flushHandler( handler );
                    break;
                case GRACEFUL:
                    if ( handler.tryFlushFromIdle() ) {
                        flushHandler( handler );
                    } else if ( !handler.tryFlushFromActive() && handler.isAcquirable() ) {
                        // concurrency caused both transitions fail but handler is still acquirable. re-schedule this task.
                        housekeepingExecutor.execute( this );
                    }
                    break;
                case LEAK:
                    if ( handler.isLeak( configuration.leakTimeout() ) && handler.tryFlushFromActive() ) {
                        flushHandler( handler );
                    }
                    break;
                case IDLE:
                    if ( allConnections.size() > configuration.minSize() && handler.tryFlushFromIdle() ) {
                        flushHandler( handler );
                    }
                    break;
                case INVALID:
                    fireBeforeConnectionValidation( listeners, handler );
                    if ( handler.tryValidationFromIdle() ) {
                        if ( handler.isValid() && handler.passValidationToIdle() ) {
                            fireOnConnectionValid( listeners, handler );
                        } else {
                            handler.failValidation();
                            fireOnConnectionInvalid( listeners, handler );
                            flushHandler( handler );
                        }
                    }
                    break;
                default:
            }
        }

        private void flushHandler(ConnectionHandler handler) {
            if ( !allConnections.remove( handler ) ) {
                return; // already removed by a concurrent caller (e.g. discarded on acquisition), that did the bookkeeping
            }
            createConnectionPermits.addAndGet( -( 1L << Integer.SIZE ) ); // removes 1 from the high bits
            metricsRepository.afterConnectionFlush();
            fireOnConnectionFlush( listeners, handler );
            housekeepingExecutor.execute( new DestroyConnectionTask( handler ) );
        }

        private void afterFlush(AgroalDataSource.FlushMode mode) {
            switch ( mode ) {
                case ALL:
                case GRACEFUL:
                case INVALID:
                case LEAK:
                case FILL:
                    fill( configuration.minSize() );
                    break;
                case IDLE:
                    break;
                default:
                    fireOnWarning( listeners, "Unsupported Flush mode " + mode );
            }
        }
    }

    // --- leak detection //

    private final class LeakTask implements Runnable {

        @Override
        public void run() {
            housekeepingExecutor.schedule( this, configuration.leakTimeout().toNanos(), NANOSECONDS );

            for ( ConnectionHandler handler : allConnections ) {
                housekeepingExecutor.execute( new LeakConnectionTask( handler ) );
            }
        }

        private class LeakConnectionTask implements Runnable {

            private final ConnectionHandler handler;

            LeakConnectionTask(ConnectionHandler handler) {
                this.handler = handler;
            }

            @Override
            public void run() {
                fireBeforeConnectionLeak( listeners, handler );
                if ( handler.isLeak( configuration.leakTimeout() ) ) {
                    metricsRepository.afterLeakDetection();
                    fireOnConnectionLeak( listeners, handler );
                }
            }
        }
    }

    // --- validation //

    private final class ValidationTask implements Runnable {

        private boolean thresholdWarning; // accessed by the housekeeping thread only

        @Override
        public void run() {
            housekeepingExecutor.schedule( this, configuration.validationTimeout().toNanos(), NANOSECONDS );

            // the threshold is checked against max size on configuration, but max size can be lowered at runtime
            if ( configuration.validationFailureFlushThreshold() > configuration.maxSize() ) {
                if ( !thresholdWarning ) {
                    thresholdWarning = true;
                    fireOnWarning( listeners, "Validation failure flush threshold is greater than max size, the pool is never flushed on failed validation" );
                }
            } else {
                thresholdWarning = false;
            }

            AtomicInteger failures = new AtomicInteger(); // failed validations in this run
            for ( ConnectionHandler handler : allConnections ) {
                housekeepingExecutor.execute( new ValidateConnectionTask( handler, failures ) );
            }
        }

        // stale pool: replace all the connections of the current generation instead of validating each of them
        private void flushStalePool(long generation) {
            long next = generation + 1;
            if ( poolGeneration.compareAndSet( generation, next ) ) {
                housekeepingExecutor.execute( new FlushTask( GRACEFUL, next ) );
            }
        }

        private class ValidateConnectionTask implements Runnable {

            private final ConnectionHandler handler;
            private final AtomicInteger failures;

            ValidateConnectionTask(ConnectionHandler handler, AtomicInteger failures) {
                this.handler = handler;
                this.failures = failures;
            }

            @Override
            public void run() {
                long generation = poolGeneration.get();
                if ( handler.getGeneration() < generation ) {
                    // stale pool already detected: the connection missed the flush (it was being established while the pool turned stale)
                    if ( handler.isAcquirable() ) {
                        housekeepingExecutor.execute( new FlushTask( GRACEFUL, handler ) );
                    }
                    return;
                }
                if ( handler.tryValidationFromIdle() && !performValidation( handler, true ) ) {
                    // the failed connection was removed from the pool by performValidation()
                    int threshold = configuration.validationFailureFlushThreshold();
                    if ( threshold > 0 && failures.incrementAndGet() >= threshold ) {
                        // too many failures in this run: the pool is stale (e.g. database failover), replace it as a whole
                        flushStalePool( generation );
                    }
                }
            }
        }
    }

    // --- reap //

    private final class ReapTask implements Runnable {

        @Override
        public void run() {
            housekeepingExecutor.schedule( this, configuration.reapTimeout().toNanos(), NANOSECONDS );

            // reset the thead local cache
            localCache.reset();

            for ( ConnectionHandler handler : allConnections ) {
                housekeepingExecutor.execute( new ReapConnectionTask( handler ) );
            }
        }

        private class ReapConnectionTask implements Runnable {

            private final ConnectionHandler handler;

            ReapConnectionTask(ConnectionHandler handler) {
                this.handler = handler;
            }

            @Override
            public void run() {
                fireBeforeConnectionReap( listeners, handler );
                if ( allConnections.size() > configuration.minSize() && handler.tryFlushFromIdle() ) {
                    if ( handler.isIdle( configuration.reapTimeout() ) ) {
                        removeFromPool( handler );
                        metricsRepository.afterConnectionReap();
                        fireOnConnectionReap( listeners, handler );
                    } else {
                        handler.markAvailable();
                        // for debug, something like: fireOnWarning( listeners,  "Connection " + handler.getConnection() + " used recently. Do not reap!" );
                    }
                }
            }
        }
    }

    // --- destroy //

    private final class DestroyConnectionTask implements Runnable {

        private final ConnectionHandler handler;

        DestroyConnectionTask(ConnectionHandler handler) {
            this.handler = handler;
        }

        @Override
        public void run() {
            fireBeforeConnectionDestroy( listeners, handler );
            try {
                fireOnConnectionDestroyInterceptor( interceptors, handler );
                handler.closeConnection();
            } catch ( SQLException e ) {
                fireOnWarning( listeners, e );
            }
            metricsRepository.afterConnectionDestroy();
            fireOnConnectionDestroy( listeners, handler );
        }
    }
}
