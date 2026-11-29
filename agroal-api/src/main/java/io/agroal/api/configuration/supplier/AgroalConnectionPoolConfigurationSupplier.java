// Copyright (C) 2017 Red Hat, Inc. and individual contributors as indicated by the @author tags.
// You may not use this file except in compliance with the Apache License, Version 2.0.

package io.agroal.api.configuration.supplier;

import io.agroal.api.AgroalPoolInterceptor;
import io.agroal.api.cache.ConnectionCache;
import io.agroal.api.cache.LocalConnectionCache;
import io.agroal.api.configuration.AgroalConnectionFactoryConfiguration;
import io.agroal.api.configuration.AgroalConnectionPoolConfiguration;
import io.agroal.api.configuration.AgroalConnectionPoolConfiguration.MultipleAcquisitionAction;
import io.agroal.api.configuration.AgroalConnectionPoolConfiguration.TransactionRequirement;
import io.agroal.api.transaction.TransactionIntegration;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.function.Function;
import java.util.function.Supplier;

import static io.agroal.api.configuration.AgroalConnectionPoolConfiguration.ConnectionValidator.emptyValidator;
import static io.agroal.api.configuration.AgroalConnectionPoolConfiguration.ExceptionSorter.emptyExceptionSorter;
import static io.agroal.api.transaction.TransactionIntegration.none;
import static java.lang.Integer.MAX_VALUE;
import static java.time.Duration.ZERO;
import static java.time.Duration.ofSeconds;

/**
 * Builder of AgroalConnectionPoolConfiguration.
 *
 * @author <a href="lbarreiro@redhat.com">Luis Barreiro</a>
 */
@SuppressWarnings( {"PackageVisibleField", "WeakerAccess"} )
public class AgroalConnectionPoolConfigurationSupplier implements Supplier<AgroalConnectionPoolConfiguration> {

    AgroalConnectionFactoryConfiguration connectionFactoryConfiguration;

    ConnectionCache connectionCache = LocalConnectionCache.single();
    TransactionIntegration transactionIntegration = none();
    TransactionRequirement transactionRequirement = TransactionRequirement.OFF;
    MultipleAcquisitionAction multipleAcquisitionAction = MultipleAcquisitionAction.LENIENT;
    boolean enhancedLeakReport;
    boolean flushOnClose;
    boolean useConnectionRequestBoundaries = true;
    boolean recoveryEnable = true;
    int initialSize;
    volatile int minSize;
    volatile int maxSize = MAX_VALUE;
    boolean validateOnBorrow;
    int establishmentRetryAttempts = 1;
    Duration establishmentRetryInterval = ofSeconds( 1 );
    AgroalConnectionPoolConfiguration.ConnectionValidator connectionValidator = emptyValidator();
    AgroalConnectionPoolConfiguration.ExceptionSorter exceptionSorter = emptyExceptionSorter();
    Duration idleValidationTimeout = ZERO;
    Duration leakTimeout = ZERO;
    Duration validationTimeout = ZERO;
    int validationFailureFlushThreshold = 1;
    Duration validationFailureBorrowWindow = ZERO;
    Duration reapTimeout = ZERO;
    Duration maxLifetime = ZERO;
    volatile Duration acquisitionTimeout = ZERO;
    Collection<AgroalPoolInterceptor> interceptors = new ArrayList<>();

    private volatile boolean lock;

    private AgroalConnectionFactoryConfigurationSupplier connectionFactoryConfigurationSupplier = new AgroalConnectionFactoryConfigurationSupplier();

    public AgroalConnectionPoolConfigurationSupplier() {
        lock = false;
    }

    public AgroalConnectionPoolConfigurationSupplier(AgroalConnectionPoolConfiguration existingConfiguration) {
        this();
        if ( existingConfiguration == null ) {
            return;
        }
        connectionFactoryConfigurationSupplier = new AgroalConnectionFactoryConfigurationSupplier( existingConfiguration.connectionFactoryConfiguration() );
        connectionCache = existingConfiguration.connectionCache();
        transactionIntegration = existingConfiguration.transactionIntegration();
        transactionRequirement = existingConfiguration.transactionRequirement();
        multipleAcquisitionAction = existingConfiguration.multipleAcquisition();
        flushOnClose = existingConfiguration.flushOnClose();
        useConnectionRequestBoundaries = existingConfiguration.useConnectionRequestBoundaries();
        recoveryEnable = existingConfiguration.recoveryEnable();
        enhancedLeakReport = existingConfiguration.enhancedLeakReport();
        initialSize = existingConfiguration.initialSize();
        minSize = existingConfiguration.minSize();
        maxSize = existingConfiguration.maxSize();
        validateOnBorrow = existingConfiguration.validateOnBorrow();
        establishmentRetryAttempts = existingConfiguration.establishmentRetryAttempts();
        establishmentRetryInterval = existingConfiguration.establishmentRetryInterval();
        connectionValidator = existingConfiguration.connectionValidator();
        exceptionSorter = existingConfiguration.exceptionSorter();
        idleValidationTimeout = existingConfiguration.idleValidationTimeout();
        leakTimeout = existingConfiguration.leakTimeout();
        validationTimeout = existingConfiguration.validationTimeout();
        validationFailureFlushThreshold = existingConfiguration.validationFailureFlushThreshold();
        validationFailureBorrowWindow = existingConfiguration.validationFailureBorrowWindow();
        reapTimeout = existingConfiguration.reapTimeout();
        maxLifetime = existingConfiguration.maxLifetime();
        acquisitionTimeout = existingConfiguration.acquisitionTimeout();
        interceptors = existingConfiguration.interceptors();
    }

    private void checkLock() {
        if ( lock ) {
            throw new IllegalStateException( "Attempt to modify an immutable configuration" );
        }
    }

    /**
     * Sets the configuration for the connection factory.
     */
    private AgroalConnectionPoolConfigurationSupplier connectionFactoryConfiguration(AgroalConnectionFactoryConfiguration configuration) {
        checkLock();
        connectionFactoryConfigurationSupplier = new AgroalConnectionFactoryConfigurationSupplier( configuration );
        return this;
    }

    /**
     * Sets the configuration for the connection factory.
     */
    public AgroalConnectionPoolConfigurationSupplier connectionFactoryConfiguration(Supplier<? extends AgroalConnectionFactoryConfiguration> supplier) {
        return connectionFactoryConfiguration( supplier.get() );
    }

    /**
     * Modifies the configuration of the connection pool.
     */
    public AgroalConnectionPoolConfigurationSupplier connectionFactoryConfiguration(Function<? super AgroalConnectionFactoryConfigurationSupplier, ? extends AgroalConnectionFactoryConfigurationSupplier> function) {
        return connectionFactoryConfiguration( function.apply( connectionFactoryConfigurationSupplier ) );
    }

    /**
     * Allows access to the configuration builder for the connection pool.
     */
    public AgroalConnectionFactoryConfigurationSupplier connectionFactoryConfiguration() {
        return connectionFactoryConfigurationSupplier;
    }

    // --- //

    /**
     * Sets the connection cache implementation. Default is {@link LocalConnectionCache#single}.
     */
    public AgroalConnectionPoolConfigurationSupplier connectionCache(ConnectionCache cache) {
        checkLock();
        connectionCache = cache;
        return this;
    }

    /**
     * Sets the transaction integration instance to use. Default is {@link TransactionIntegration#none()}.
     */
    public AgroalConnectionPoolConfigurationSupplier transactionIntegration(TransactionIntegration integration) {
        checkLock();
        transactionIntegration = integration;
        return this;
    }

    /**
     * Sets the transaction requirements for the pool. Default is {@link TransactionRequirement#OFF}.
     */
    public AgroalConnectionPoolConfigurationSupplier transactionRequirement(TransactionRequirement requirement) {
        checkLock();
        transactionRequirement = requirement;
        return this;
    }

    /**
     * Enables enhanced leak report.
     */
    public AgroalConnectionPoolConfigurationSupplier enhancedLeakReport() {
        return enhancedLeakReport( true );
    }

    /**
     * Sets the behaviour of the pool when a thread tries to acquire multiple connections. Default is {@link MultipleAcquisitionAction#LENIENT}
     */
    @SuppressWarnings( "deprecation" )
    public AgroalConnectionPoolConfigurationSupplier multipleAcquisition(MultipleAcquisitionAction action) {
        checkLock();
        multipleAcquisitionAction = action == MultipleAcquisitionAction.OFF ? MultipleAcquisitionAction.LENIENT : action;
        return this;
    }

    /**
     * Enables or disables enhanced leak report. Default is false.
     */
    public AgroalConnectionPoolConfigurationSupplier enhancedLeakReport(boolean enhanced) {
        checkLock();
        enhancedLeakReport = enhanced;
        return this;
    }

    /**
     * Enables flushing of connections on close.
     */
    public AgroalConnectionPoolConfigurationSupplier flushOnClose() {
        return flushOnClose( true );
    }

    /**
     * Enables or disables flushing of connections on close. Default is false.
     */
    public AgroalConnectionPoolConfigurationSupplier flushOnClose(boolean flush) {
        checkLock();
        flushOnClose = flush;
        return this;
    }

    /**
     * Enables the pool to drive the JDBC 4.3 Request Boundaries API.
     */
    public AgroalConnectionPoolConfigurationSupplier useConnectionRequestBoundaries() {
        return useConnectionRequestBoundaries( true );
    }

    /**
     * Enables or disables the pool calling {@link java.sql.Connection#beginRequest()} on checkout and
     * {@link java.sql.Connection#endRequest()} on return. Default is true. Set to false to stop the pool from making
     * these calls, for instance when a driver that implements them throws from them.
     * See {@link AgroalConnectionPoolConfiguration#useConnectionRequestBoundaries()}.
     */
    public AgroalConnectionPoolConfigurationSupplier useConnectionRequestBoundaries(boolean useRequestBoundaries) {
        checkLock();
        useConnectionRequestBoundaries = useRequestBoundaries;
        return this;
    }

    public AgroalConnectionPoolConfigurationSupplier recoveryEnable() {
        return recoveryEnable( true );
    }

    public AgroalConnectionPoolConfigurationSupplier recoveryEnable(boolean enable) {
        checkLock();
        recoveryEnable = enable;
        return this;
    }
    /**
     * Sets the number of connections when the pool starts. Must not be negative. Default is zero.
     */
    public AgroalConnectionPoolConfigurationSupplier initialSize(int size) {
        checkLock();
        initialSize = size;
        return this;
    }

    /**
     * Sets the minimum number of connections on the pool. Must not be negative and smaller than max. Default is zero.
     */
    public AgroalConnectionPoolConfigurationSupplier minSize(int size) {
        checkLock();
        minSize = size;
        return this;
    }

    /**
     * Sets the maximum number of connections on the pool. Must not be negative. Required.
     */
    public AgroalConnectionPoolConfigurationSupplier maxSize(int size) {
        checkLock();
        maxSize = size;
        return this;
    }

    /**
     * Sets the number of retry attempts for connection establishment. Default is 1.
     */
    public AgroalConnectionPoolConfigurationSupplier establishmentRetryAttempts(int attempts) {
        checkLock();
        establishmentRetryAttempts = attempts;
        return this;
    }

    /**
     * Sets the amount of time between attempts to establish a new connection. Default is 1 second between attempts.
     */
    public AgroalConnectionPoolConfigurationSupplier establishmentRetryInterval(Duration interval) {
        checkLock();
        establishmentRetryInterval = interval;
        return this;
    }

    /**
     * Enables validation on borrow. Default is false.
     */
    public AgroalConnectionPoolConfigurationSupplier validateOnBorrow(boolean validate) {
        checkLock();
        validateOnBorrow = validate;
        return this;
    }

    /**
     * Sets the connection validation method. Default {@link AgroalConnectionPoolConfiguration.ConnectionValidator#emptyValidator()}
     */
    public AgroalConnectionPoolConfigurationSupplier connectionValidator(AgroalConnectionPoolConfiguration.ConnectionValidator validator) {
        checkLock();
        connectionValidator = validator;
        return this;
    }

    /**
     * Sets the exception sorter. Default {@link AgroalConnectionPoolConfiguration.ExceptionSorter#emptyExceptionSorter()}
     */
    public AgroalConnectionPoolConfigurationSupplier exceptionSorter(AgroalConnectionPoolConfiguration.ExceptionSorter sorter) {
        checkLock();
        exceptionSorter = sorter;
        return this;
    }

    /**
     * Sets the duration of the acquisition timeout. Default is {@link Duration#ZERO} meaning that a thread will wait indefinitely.
     */
    public AgroalConnectionPoolConfigurationSupplier acquisitionTimeout(Duration timeout) {
        checkLock();
        acquisitionTimeout = timeout;
        return this;
    }

    /**
     * Sets the duration of idle time for foreground validation to be executed. Default is {@link Duration#ZERO} meaning that this feature is disabled.
     */
    public AgroalConnectionPoolConfigurationSupplier idleValidationTimeout(Duration timeout) {
        checkLock();
        idleValidationTimeout = timeout;
        return this;
    }

    /**
     * Sets the duration of the leak timeout detection. Default is {@link Duration#ZERO} meaning that this feature is disabled.
     */
    public AgroalConnectionPoolConfigurationSupplier leakTimeout(Duration timeout) {
        checkLock();
        leakTimeout = timeout;
        return this;
    }

    /**
     * Sets the duration of background validation interval. Default is {@link Duration#ZERO} meaning that this feature is disabled.
     */
    public AgroalConnectionPoolConfigurationSupplier validationTimeout(Duration timeout) {
        checkLock();
        validationTimeout = timeout;
        return this;
    }

    /**
     * Sets the number of connections that must fail background validation in the same validation run for the whole pool to be flushed.
     * Default is 1, i.e. the pool is flushed on the first failed validation. Connections commonly become invalid a few at a time
     * (idle sessions dropped by a firewall or killed by the database, a validation timed out under load), a larger value avoids
     * replacing the whole pool in these cases. See {@link AgroalConnectionPoolConfiguration#validationFailureFlushThreshold()}.
     */
    public AgroalConnectionPoolConfigurationSupplier validationFailureFlushThreshold(int threshold) {
        checkLock();
        validationFailureFlushThreshold = threshold;
        return this;
    }

    /**
     * Sets the duration for which every connection is validated on borrow after one has been found to be unusable.
     * Default is {@link Duration#ZERO} meaning that this feature is disabled. Useful against a database node or a
     * connection pooler that drains its clients gracefully, closing each connection once its transaction ends, which
     * no amount of idle validation can detect. See {@link AgroalConnectionPoolConfiguration#validationFailureBorrowWindow()}.
     */
    public AgroalConnectionPoolConfigurationSupplier validationFailureBorrowWindow(Duration window) {
        checkLock();
        validationFailureBorrowWindow = window;
        return this;
    }

    /**
     * Sets the duration for eviction of idle connections. Default is {@link Duration#ZERO} meaning that this feature is disabled.
     */
    public AgroalConnectionPoolConfigurationSupplier reapTimeout(Duration timeout) {
        checkLock();
        reapTimeout = timeout;
        return this;
    }

    /**
     * Sets the duration for the lifetime of connections. Default is {@link Duration#ZERO} meaning that this feature is disabled.
     */
    public AgroalConnectionPoolConfigurationSupplier maxLifetime(Duration time) {
        checkLock();
        maxLifetime = time;
        return this;
    }

    public AgroalConnectionPoolConfigurationSupplier addInterceptor(AgroalPoolInterceptor poolInterceptor) {
        checkLock();
        interceptors.add(poolInterceptor);
        return this;
    }

    // --- //

    private void validate() {
        if ( lock ) {
            throw new IllegalStateException( "Configuration already supplied" );
        }
        if ( maxSize == MAX_VALUE ) {
            throw new IllegalArgumentException( "max size attribute is mandatory" );
        }
        if ( maxSize <= 0 ) {
            throw new IllegalArgumentException( "A Positive max size is required" );
        }
        if ( minSize < 0 ) {
            throw new IllegalArgumentException( "Invalid min size: smaller than 0" );
        }
        if ( minSize > maxSize ) {
            throw new IllegalArgumentException( "Invalid min size: greater than max size" );
        }
        if ( initialSize < 0 ) {
            throw new IllegalArgumentException( "Invalid value for initial size. Must not be negative, and ideally between min size and max size" );
        }
        if ( establishmentRetryAttempts < 0 ) {
            throw new IllegalArgumentException( "Number of establishment retry attempts must not be negative" );
        }
        if ( establishmentRetryInterval.isNegative() ) {
            throw new IllegalArgumentException( "Establishment retry interval must not be negative" );
        }
        if ( acquisitionTimeout.isNegative() ) {
            throw new IllegalArgumentException( "Acquisition timeout must not be negative" );
        }
        if ( idleValidationTimeout.isNegative() ) {
            throw new IllegalArgumentException( "Idle validation timeout must not be negative" );
        }
        if ( leakTimeout.isNegative() ) {
            throw new IllegalArgumentException( "Leak detection timeout must not be negative" );
        }
        if ( reapTimeout.isNegative() ) {
            throw new IllegalArgumentException( "Reap timeout must not be negative" );
        }
        if ( maxLifetime.isNegative() ) {
            throw new IllegalArgumentException( "Max Lifetime must not be negative" );
        }
        if ( validationTimeout.isNegative() ) {
            throw new IllegalArgumentException( "Validation timeout must not be negative" );
        }
        if ( validationFailureFlushThreshold < 0 ) {
            throw new IllegalArgumentException( "Validation failure flush threshold must not be negative" );
        }
        if ( validationFailureFlushThreshold > maxSize ) {
            throw new IllegalArgumentException( "Validation failure flush threshold must not be greater than max size" );
        }
        if ( validationFailureBorrowWindow.isNegative() ) {
            throw new IllegalArgumentException( "Validation failure borrow window must not be negative" );
        }
        if ( connectionFactoryConfigurationSupplier == null ) {
            throw new IllegalArgumentException( "Connection factory configuration not defined" );
        }
        connectionFactoryConfiguration = connectionFactoryConfigurationSupplier.get();
    }

    @Override
    @SuppressWarnings( "ReturnOfInnerClass" )
    public AgroalConnectionPoolConfiguration get() {
        validate();
        lock = true;

        return new AgroalConnectionPoolConfiguration() {

            @Override
            public AgroalConnectionFactoryConfiguration connectionFactoryConfiguration() {
                return connectionFactoryConfiguration;
            }

            @Override
            public ConnectionCache connectionCache() {
                return connectionCache;
            }

            @Override
            public TransactionIntegration transactionIntegration() {
                return transactionIntegration;
            }

            @Override
            public TransactionRequirement transactionRequirement() {
                return transactionRequirement;
            }

            @Override
            public boolean enhancedLeakReport() {
                return enhancedLeakReport;
            }

            @Override
            public boolean flushOnClose() {
                return flushOnClose;
            }

            @Override
            public boolean useConnectionRequestBoundaries() {
                return useConnectionRequestBoundaries;
            }

            @Override
            public boolean recoveryEnable() {
                return recoveryEnable;
            }

            @Override
            public int establishmentRetryAttempts() {
                return establishmentRetryAttempts;
            }

            @Override
            public Duration establishmentRetryInterval() {
                return establishmentRetryInterval;
            }

            @Override
            public MultipleAcquisitionAction multipleAcquisition() {
                return multipleAcquisitionAction;
            }

            @Override
            public int initialSize() {
                return initialSize;
            }

            @Override
            public int minSize() {
                return minSize;
            }

            @Override
            public void setMinSize(int size) {
                if ( size < 0 ) {
                    throw new IllegalArgumentException( "Invalid min size: smaller than 0" );
                }
                if ( size > maxSize ) {
                    throw new IllegalArgumentException( "Invalid min size: greater than max size" );
                }
                minSize = size;
            }

            @Override
            public int maxSize() {
                return maxSize;
            }

            @Override
            public void setMaxSize(int size) {
                if ( size <= 0 ) {
                    throw new IllegalArgumentException( "A Positive max size is required" );
                }
                if ( size < minSize ) {
                    throw new IllegalArgumentException( "Invalid max size: smaller than min size" );
                }
                maxSize = size;
            }

            @Override
            public Duration acquisitionTimeout() {
                return acquisitionTimeout;
            }

            @Override
            public void setAcquisitionTimeout(Duration timeout) {
                if ( timeout.isNegative() ) {
                    throw new IllegalArgumentException( "Acquisition timeout must not be negative" );
                }
                acquisitionTimeout = timeout;
            }

            @Override
            public boolean validateOnBorrow() {
                return validateOnBorrow;
            }

            @Override
            public ConnectionValidator connectionValidator() {
                return connectionValidator;
            }

            @Override
            public ExceptionSorter exceptionSorter() {
                return exceptionSorter;
            }

            @Override
            public Duration idleValidationTimeout() {
                return idleValidationTimeout;
            }

            @Override
            public Duration leakTimeout() {
                return leakTimeout;
            }

            @Override
            public Duration validationTimeout() {
                return validationTimeout;
            }

            @Override
            public int validationFailureFlushThreshold() {
                return validationFailureFlushThreshold;
            }

            @Override
            public Duration validationFailureBorrowWindow() {
                return validationFailureBorrowWindow;
            }

            @Override
            public Duration reapTimeout() {
                return reapTimeout;
            }

            @Override
            public Duration maxLifetime() {
                return maxLifetime;
            }

            @Override
            public Collection<AgroalPoolInterceptor> interceptors() {
                return interceptors;
            }
        };
    }
}
