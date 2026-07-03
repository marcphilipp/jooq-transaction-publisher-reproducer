package org.jooq.mcve.test;

import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.jooq.mcve.java.postgres.tables.records.TestRecord;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.reactivestreams.Publisher;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.ResourceReaper;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

import static io.r2dbc.spi.ConnectionFactoryOptions.DATABASE;
import static io.r2dbc.spi.ConnectionFactoryOptions.DRIVER;
import static io.r2dbc.spi.ConnectionFactoryOptions.HOST;
import static io.r2dbc.spi.ConnectionFactoryOptions.PASSWORD;
import static io.r2dbc.spi.ConnectionFactoryOptions.PORT;
import static io.r2dbc.spi.ConnectionFactoryOptions.USER;
import static java.util.Objects.requireNonNull;
import static org.jooq.mcve.java.postgres.Tables.TEST;
import static org.junit.Assert.assertEquals;

/**
 * Reproducer for https://github.com/jOOQ/jOOQ/issues/16401
 *
 * <p>{@code transactionPublisher} forwards results to the downstream subscriber via
 * {@code subscriber::onNext} and only commits the transaction on the inner publisher's
 * {@code onComplete} (see {@code R2DBC.java}). Therefore, any downstream operator reacting to
 * {@code onNext} runs <em>before</em> the transaction is committed and, on a separate
 * connection, observes the pre-transaction state — unlike the blocking
 * {@code transactionResult(...)}, after which the change is guaranteed to be visible.
 */
public class TransactionPublisherTest {

    static PostgreSQLContainer<?> db;
    static ConnectionFactory connectionFactory;
    static DSLContext dsl;

    @BeforeClass
    public static void init() {
        db = new PostgreSQLContainer<>("postgres:latest")
                .withUsername("postgres")
                .withPassword("postgres")
                .withDatabaseName("postgres")
                .withInitScript("db/migration/init.sql");
        db.start();

        connectionFactory = ConnectionFactories.get(ConnectionFactoryOptions.builder()
                .option(DRIVER, "postgresql")
                .option(HOST, db.getHost())
                .option(PORT, db.getFirstMappedPort())
                .option(DATABASE, "postgres")
                .option(USER, "postgres")
                .option(PASSWORD, "postgres")
                .build());

        dsl = DSL.using(connectionFactory, SQLDialect.POSTGRES);
    }

    @AfterClass
    public static void end() {
        if (db != null) {
            ResourceReaper.instance().stopAndRemoveContainer(db.getContainerId(), db.getDockerImageName());
        }
    }

    @Test
    public void transactionPublisherCommitsTooLate() {
        int oldValue = 0;
        int newValue = 42;

        int id = requireNonNull(insertValue(dsl, oldValue).block());

        Publisher<Integer> transactionPublisher = dsl.transactionPublisher(txn ->
                updateValue(txn.dsl(), id, newValue).flux()
                        .concatWith(Mono.delay(Duration.ofMillis(100)).then(Mono.empty())));

        // Changing `Mono.from` to `Flux.from` below fixes the issue
        int downstreamValue = requireNonNull(Mono.from(transactionPublisher)
                .then(selectValue(id))
                .block());

        assertEquals("downstream saw state from before transaction", newValue, downstreamValue);
    }

    private static Mono<Integer> insertValue(DSLContext ctx, int value) {
        return Mono.from(
                ctx.insertInto(TEST)
                        .set(TEST.CD, value)
                        .returning()
        ).map(TestRecord::getId);
    }

    private static Mono<Integer> updateValue(DSLContext ctx, int id, int value) {
        return Mono.from(
                ctx.update(TEST)
                        .set(TEST.CD, value)
                        .where(TEST.ID.eq(id))
        );
    }

    private static Mono<Integer> selectValue(int id) {
        return Mono.from(dsl.selectFrom(TEST).where(TEST.ID.eq(id)))
                .map(TestRecord::getCd);
    }
}
