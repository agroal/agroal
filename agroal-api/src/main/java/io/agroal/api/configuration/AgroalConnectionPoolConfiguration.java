// Copyright (C) 2017 Red Hat, Inc. and individual contributors as indicated by the @author tags.
// You may not use this file except in compliance with the Apache License, Version 2.0.

package io.agroal.api.configuration;

import io.agroal.api.AgroalPoolInterceptor;
import io.agroal.api.cache.ConnectionCache;
import io.agroal.api.transaction.TransactionIntegration;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.concurrent.Executor;

/**
 * The configuration of the connection pool.
 *
 * @author <a href="lbarreiro@redhat.com">Luis Barreiro</a>
 */
public interface AgroalConnectionPoolConfiguration {

    /**
     * Configuration for the connection factory.
     */
    AgroalConnectionFactoryConfiguration connectionFactoryConfiguration();

    /**
     * The connection validation method. Allows customization of the validation operation.
     */
    ConnectionValidator connectionValidator();

    /**
     * Allows a custom exception sorter. This determines if a connection is still usable after an exception.
     */
    ExceptionSorter exceptionSorter();

    /**
     * Customizable strategy for connection caching.
     */
    ConnectionCache connectionCache();

    /**
     * The transaction layer integration to use.
     */
    TransactionIntegration transactionIntegration();

    /**
     * Requires connections to be enlisted into a transaction.
     */
    TransactionRequirement transactionRequirement();

    /**
     * Validates connections before being acquired (foreground validation) overriding any idle timeout.
     * Because of the overhead of performing validation on every call, it's recommended to rely on idle valdation instead.
     */
    boolean validateOnBorrow();

    /**
     * Connections idle for longer than this time period are validated before being acquired (foreground validation).
     * A duration of {@link Duration#ZERO} means that this feature is disabled.
     */
    Duration idleValidationTimeout();

    /**
     * Connections acquired for longer than this time period may be reported as leaking.
     * A duration of {@link Duration#ZERO} means that this feature is disabled.
     */
    Duration leakTimeout();

    /**
     * Connections idle for longer than this time period are validated (background validation).
     * A duration of {@link Duration#ZERO} means that this feature is disabled.
     */
    Duration validationTimeout();

    /**
     * Number of connections that must fail background validation in the same validation run for the pool to be considered stale
     * (e.g. after a database failover). The pool is then flushed gracefully instead of having each of its connections validated:
     * idle connections are flushed, connections in use are flushed when returned and connections not validated yet are discarded
     * on acquisition. Below this number only the connections that failed validation are removed.
     * A value of 1 flushes the pool on the first failed validation, a value of 0 never flushes the pool.
     * Failed validations on acquisition (validation on borrow, idle validation) remove the connection and do not count.
     * <p>
     * Connections commonly become invalid for reasons that affect only some of them: idle sessions dropped by a firewall
     * or killed by the database after an idle timeout, sessions killed by an administrator, a validation that timed out
     * under load. A value greater than 1 keeps the rest of the pool in these cases, while a database failover, where all
     * idle connections fail in the same run, still flushes the pool.
     */
    int validationFailureFlushThreshold();

    /**
     * Duration for which every connection is validated before being acquired (foreground validation) after a connection
     * has been found to be unusable, overriding {@link #idleValidationTimeout()}. The window opens whenever a connection
     * fails validation, throws an exception the {@link ExceptionSorter} classifies as fatal, or cannot be reset when it
     * is returned to the pool; each new occurrence extends it.
     * A duration of {@link Duration#ZERO} means that this feature is disabled.
     * <p>
     * A connection closed by the peer while it was checked out cannot be detected without a round trip, and the pool has
     * no reason to make one: the connection was in use a moment ago, so {@link #idleValidationTimeout()} does not consider
     * it idle. That is what happens when a database node or a connection pooler drains its clients gracefully, closing
     * each connection as soon as its current transaction ends. {@link #validateOnBorrow()} catches it, at the cost of a
     * round trip on every acquisition for the whole life of the pool.
     * <p>
     * This setting pays that cost only while something is known to be wrong: nothing in steady state, validation on borrow
     * for the duration of the window once a connection has been found dead. Unlike {@link #validationFailureFlushThreshold()},
     * which replaces the pool as a whole, every connection is validated individually, so connections to nodes that are
     * still healthy are kept and only the dead ones are replaced. The two compose: the first failure opens this window,
     * and failures reaching the flush threshold in the same background validation run still flush the pool.
     * <p>
     * Requires a {@link #connectionValidator()}, and an {@link #exceptionSorter()} for a failure the application sees to
     * open the window. The first connection handed out after it was closed still fails, as the pool cannot know before
     * something tells it; the window is what keeps that from happening to the connections that follow.
     */
    Duration validationFailureBorrowWindow();

    /**
     * Connections idle for longer than this time period are flushed from the pool.
     * A duration of {@link Duration#ZERO} means that this feature is disabled.
     */
    Duration reapTimeout();

    /**
     * Connections that are older than this time period are flushed from the pool.
     * A duration of {@link Duration#ZERO} means that this feature is disabled.
     */
    Duration maxLifetime();

    /**
     * Provides detailed insights of the connection status when it's reported as a leak (as INFO messages on AgroalDataSourceListener).
     */
    boolean enhancedLeakReport();

    /**
     * If connections should be flushed when returning to the pool.
     */
    boolean flushOnClose();

    /**
     * If the pool drives the JDBC 4.3 Request Boundaries API, calling {@link java.sql.Connection#beginRequest()} when a
     * connection is handed out and {@link java.sql.Connection#endRequest()} when it is returned, as recommended by the
     * JDBC specification for connection pooling managers. Default is true.
     * <p>
     * Both methods have a no-op default implementation in {@link java.sql.Connection}, so for the majority of drivers
     * these calls do nothing. A driver that does implement them may also throw from them, and in that case the exception
     * fails the acquisition of the connection (for {@code beginRequest()}) or is reported to the listeners as a warning
     * (for {@code endRequest()}). Setting this to false stops the pool from making these calls, which restores the
     * behaviour of pools prior to the introduction of this feature.
     * <p>
     * This setting only applies to the calls made by the pool. An explicit {@code beginRequest()} or {@code endRequest()}
     * on a connection obtained from this pool is always delegated to the driver, as required by the JDBC contract.
     */
    boolean useConnectionRequestBoundaries();

    /**
     * If connections from this pool should be used during recovery. For XA pools it is vital that recovery is enabled
     * on at least one connection pool to the same database and therefore the default is true.
     * <p>
     * Normally a transaction manager will call xa_recover () on a connection during recovery to obtain a list of
     * transaction branches that are currently in a prepared or heuristically completed state. However, it can
     * happen that multiple XA connections connect to the same database which would all return the same set of branches
     * and for performance reasons only one should be used for recover() calls.
     */
    boolean recoveryEnable();

    /**
     * The number of additional attempts to establish a connection if the first fails.
     */
    int establishmentRetryAttempts();

    /**
     * The amount of time between attempts to establish a new connection.
     */
    Duration establishmentRetryInterval();

    /**
     * Behaviour when a thread tries to acquire multiple connections.
     */
    MultipleAcquisitionAction multipleAcquisition();

    /**
     * The number of connections to be created when the pool starts. Can be smaller than min or bigger than max.
     */
    int initialSize();

    // --- Mutable attributes //

    /**
     * The minimum number of connections on the pool. If the pool has to flush connections it may create connections to keep this amount.
     */
    int minSize();

    /**
     * Sets a new minimum number of connections on the pool. When this value increase the pool may temporarily have less connections than the minimum.
     */
    void setMinSize(int size);

    /**
     * The maximum number of connections on the pool. When the number of acquired connections is equal to this value, further requests will block.
     */
    int maxSize();

    /**
     * Sets a new maximum number of connections on the pool. When this value decreases the pool may temporarily have more connections than the maximum.
     */
    void setMaxSize(int size);

    /**
     * The maximum amount of time a thread may be blocked waiting for a connection. If this time expires and still no connection is available, an exception is thrown.
     * A duration of {@link Duration#ZERO} means that a thread will wait indefinitely.
     * In Pool-less this timeout can add to {@link AgroalConnectionFactoryConfiguration#loginTimeout()}.
     */
    Duration acquisitionTimeout();

    /**
     * Sets a new amount of time a thread may be blocked. Threads already blocked when this value changes do not see the new value when they unblock.
     * A duration of {@link Duration#ZERO} means that a thread will wait indefinitely.
     */
    void setAcquisitionTimeout(Duration timeout);

    /**
     * The Collection of AgroalPoolInterceptors to be set to the pool.
     */
    Collection<AgroalPoolInterceptor> interceptors();

    // --- //

    /**
     * Modes available for transaction requirement.
     */
    enum TransactionRequirement {
        /**
         * Enlistment not required.
         */
        OFF,
        /**
         * Warn if not enlisted.
         */
        WARN,
        /**
         * Throw exception if not enlisted.
         */
        STRICT
    }

    /**
     * Action to perform on acquisition of multiple connections by the same thread.
     */
    enum MultipleAcquisitionAction {
        /**
         * No restriction.
         */
        LENIENT,
        /**
         * No restriction.
         * @deprecated Use {@link #LENIENT} instead.
         */
        @Deprecated
        OFF,
        /**
         * Warn if thread already holds a connection.
         */
        WARN,
        /**
         * Enforces single connection by throwing exception.
         */
        STRICT
    }

    // --- //

    /**
     * Interface for custom connection validation strategies.
     */
    interface ConnectionValidator {

        // extra buffer so setQueryTimeout can cancel the statement cleanly before the network timeout forces the socket closed
        Duration NETWORK_TIMEOUT_BUFFER = Duration.ofSeconds( 5 );

        /**
         * The default validation strategy {@link Connection#isValid(int)}
         */
        static ConnectionValidator defaultValidator() {
            return new ConnectionValidator() {
                @Override
                public boolean isValid(Connection connection) {
                    try {
                        return connection.isValid( 0 );
                    } catch ( Exception t ) {
                        return false;
                    }
                }
            };
        }

        /**
         * The default validation strategy with a timeout (in seconds).
         * If the timeout period expires before the operation completes, the connection is invalidated.
         */
        static ConnectionValidator defaultValidatorWithTimeout(int timeout) {
            return new ConnectionValidator() {
                @Override
                public boolean isValid(Connection connection) {
                    try {
                        return connection.isValid( timeout );
                    } catch ( Exception t ) {
                        return false;
                    }
                }
            };
        }

        /**
         * A validator that never invalidates connections.
         */
        static ConnectionValidator emptyValidator() {
            return new ConnectionValidator() {
                @Override
                public boolean isValid(Connection connection) {
                    return true;
                }
            };
        }

        /**
         * A validator that uses the provided SQL statement for validation with a timeout (in seconds).
         * If the timeout period expires before the operation completes, the connection is invalidated.
         * A timeout of 0 means no timeout.
         *
         */
        static ConnectionValidator sqlValidator(String sql, int timeoutSeconds) {
            Duration duration = Duration.ofSeconds( timeoutSeconds );
            return sqlValidator( sql, duration );
        }

        /**
         * A validator that uses the provided SQL statement for validation with a query timeout.
         * If the query timeout period expires before the operation completes, the connection is invalidated.
         * A query timeout of zero means no timeout.
         */
        static ConnectionValidator sqlValidator(String sql, Duration queryTimeout) {
            return sqlValidator( sql, queryTimeout, queryTimeout.isZero() ? null : queryTimeout.plus( NETWORK_TIMEOUT_BUFFER ) );
        }

        /**
         * A validator that uses the provided SQL statement for validation with a query timeout and a configurable network timeout.
         * If the timeout period expires before the operation completes, the connection is invalidated.
         * A timeout of zero means no timeout.
         * The network timeout should be greater than the query timeout to allow the query timeout to cancel the statement
         * cleanly before the network timeout forces the socket closed.
         * A null network timeout will keep the connection's network timeout configuration unchanged
         */
        static ConnectionValidator sqlValidator(String sql, Duration queryTimeout, Duration networkTimeout) {
            return new ConnectionValidator() {
                @Override
                public boolean isValid(Connection connection) {
                    Executor executor = Runnable::run;
                    int originalNetworkTimeout = 0;
                    if ( networkTimeout != null ) {
                        try {
                            originalNetworkTimeout = connection.getNetworkTimeout();
                            connection.setNetworkTimeout( executor, (int) networkTimeout.toMillis() );
                        } catch ( Exception ignore ) {
                            // driver may not support network timeout
                        }
                    }
                    try (var statement = connection.createStatement()) {
                        statement.setQueryTimeout( (int) queryTimeout.toSeconds() );
                        statement.execute( sql );
                        return true;
                    } catch ( Exception t ) {
                        return false;
                    } finally {
                        if ( networkTimeout != null ) {
                            try {
                                connection.setNetworkTimeout( executor, originalNetworkTimeout );
                            } catch ( Exception ignore ) {
                                // driver may not support network timeout
                            }
                        }
                    }
                }
            };
        }
        // --- //

        /**
         * @return true if a connection is valid, false otherwise
         */
        boolean isValid(Connection connection);
    }

    // --- //

    /**
     * Interface for custom exception sorter strategies. Determines if a connection is still usable after an exception occurs.
     */
    interface ExceptionSorter {

        /**
         * Default exception sorter. Does not treat any exception as fatal.
         */
        static ExceptionSorter defaultExceptionSorter() {
            return new ExceptionSorter() {
                @Override
                public boolean isFatal(SQLException se) {
                    return false;
                }
            };
        }

        /**
         * Never treat an exception as fatal.
         */
        static ExceptionSorter emptyExceptionSorter() {
            return new ExceptionSorter() {
                @Override
                public boolean isFatal(SQLException se) {
                    return false;
                }
            };
        }

        /**
         * Treats every exception as fatal.
         */
        static ExceptionSorter fatalExceptionSorter() {
            return new ExceptionSorter() {
                @Override
                public boolean isFatal(SQLException se) {
                    return true;
                }
            };
        }

        // --- //

        /**
         * @return true if an exception is considered fatal and the connection is not able for further use, false otherwise
         */
        boolean isFatal(SQLException se);
    }
}
