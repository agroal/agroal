package io.agroal.tests.tx;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Logger;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.JdbcDatabaseContainer;

import io.agroal.api.AgroalDataSource;
import io.agroal.tests.Datasources;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reproducer for https://github.com/agroal/agroal/issues/238.
 * <p>
 * The application turns auto-commit off (or borrows from a pool that is configured with auto-commit off), does some
 * work, and then fails before {@code commit()}. try-with-resources closes the connection with the transaction still
 * open. The pool returns the handler through {@code ConnectionHandler.resetConnection()}, which restores the dirty
 * attributes but never rolls back, so the half-done unit of work is not discarded:
 * <ul>
 * <li>with the pool configured with auto-commit on, the reset calls {@code setAutoCommit(true)}, which JDBC defines
 * as committing the open transaction;</li>
 * <li>with the pool configured with auto-commit off, nothing is reset at all, the transaction stays open on the
 * pooled connection, and the next, unrelated borrower commits it along with its own work.</li>
 * </ul>
 * Both tests use a pool of {@code maxSize = 1}, so the next borrower is guaranteed to get the very same physical
 * connection back, and read the committed state from a second data source so that the assertion never sees the
 * uncommitted rows of its own session.
 */
abstract class AbandonedTransactionTestBase {

    private static final Logger logger = Logger.getLogger( AbandonedTransactionTestBase.class.getName() );

    abstract JdbcDatabaseContainer<?> container();

    String createTableDDL() {
        return "CREATE TABLE ledger ( id INT PRIMARY KEY )";
    }

    String dropTableDDL() {
        return "DROP TABLE ledger";
    }

    // --- //

    @Test
    @DisplayName( "A transaction that never reached commit() is committed by the pool's auto-commit reset" )
    void abandonedTransactionCommittedByReset() throws SQLException {
        try ( AgroalDataSource pool = Datasources.createDataSource( container(), true );
              AgroalDataSource observer = Datasources.createDataSource( container() ) ) {

            recreateTable( observer );

            try ( Connection connection = pool.getConnection() ) {
                connection.setAutoCommit( false );
                insert( connection, 1 );
                // the application threw here: close() runs, commit() never does
            }

            List<Integer> committed = idsVisibleTo( observer );
            logger.info( "Rows after the abandoned transaction was returned to the pool: " + committed );

            assertThat( committed )
                    .as( "rows of a transaction that never reached commit() must not be in the table" )
                    .isEmpty();
        }
    }

    @Test
    @DisplayName( "A transaction that never reached commit() is committed by the next, unrelated borrower" )
    void abandonedTransactionCommittedByNextBorrower() throws SQLException {
        try ( AgroalDataSource pool = Datasources.createDataSource( container(), false );
              AgroalDataSource observer = Datasources.createDataSource( container() ) ) {

            recreateTable( observer );

            try ( Connection connection = pool.getConnection() ) {
                insert( connection, 1 );
                // the application threw here: close() runs, commit() never does
            }

            // maxSize is 1, so this unrelated borrower gets the very same physical connection back
            try ( Connection connection = pool.getConnection() ) {
                insert( connection, 2 );
                connection.commit();
            }

            List<Integer> committed = idsVisibleTo( observer );
            logger.info( "Rows after the next borrower committed its own work: " + committed );

            assertThat( committed )
                    .as( "only the work of the borrower that called commit() must be in the table" )
                    .containsExactly( 2 );
        }
    }

    // --- //

    private void recreateTable(AgroalDataSource dataSource) throws SQLException {
        try ( Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement() ) {
            try {
                statement.execute( dropTableDDL() );
            } catch ( SQLException e ) {
                logger.fine( "Table did not exist: " + e.getMessage() );
            }
            statement.execute( createTableDDL() );
        }
    }

    private static void insert(Connection connection, int id) throws SQLException {
        try ( Statement statement = connection.createStatement() ) {
            statement.execute( "INSERT INTO ledger (id) VALUES (" + id + ")" );
        }
    }

    private static List<Integer> idsVisibleTo(AgroalDataSource dataSource) throws SQLException {
        List<Integer> ids = new ArrayList<>();
        try ( Connection connection = dataSource.getConnection();
              Statement statement = connection.createStatement();
              ResultSet resultSet = statement.executeQuery( "SELECT id FROM ledger ORDER BY id" ) ) {
            while ( resultSet.next() ) {
                ids.add( resultSet.getInt( 1 ) );
            }
        }
        return ids;
    }
}
