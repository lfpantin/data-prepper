/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.mongo.stream;

import com.mongodb.client.MongoChangeStreamCursor;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Aggregates;
import com.mongodb.client.model.Projections;
import com.mongodb.client.model.changestream.ChangeStreamDocument;
import com.mongodb.client.model.changestream.FullDocument;
import io.micrometer.core.instrument.Counter;
import org.bson.BsonDocument;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.MockedStatic;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.plugins.mongo.buffer.RecordBufferWriter;
import org.opensearch.dataprepper.plugins.mongo.client.MongoDBConnection;
import org.opensearch.dataprepper.plugins.mongo.configuration.MongoDBSourceConfig;
import org.opensearch.dataprepper.plugins.mongo.converter.PartitionKeyRecordConverter;
import org.opensearch.dataprepper.plugins.mongo.coordination.partition.StreamPartition;
import org.opensearch.dataprepper.plugins.mongo.coordination.state.StreamProgressState;
import org.opensearch.dataprepper.plugins.mongo.model.S3PartitionStatus;
import org.opensearch.dataprepper.plugins.mongo.utils.DocumentDBSourceAggregateMetrics;
import org.testcontainers.containers.MongoDBContainer;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StreamWorkerResumeTokenIT {
    private static final String MONGODB_IMAGE = "mongo:6.0";
    private static final int CHECKPOINT_INTERVAL_MILLIS = 1000;
    private static final Duration PERIODIC_CHECKPOINT_TIMEOUT = Duration.ofSeconds(40);

    private static MongoDBContainer mongoDBContainer;

    private MongoClient mongoClient;
    private String databaseName;
    private String collectionName;
    private MongoCollection<Document> collection;

    @BeforeAll
    public static void startMongoDB() {
        mongoDBContainer = new MongoDBContainer(MONGODB_IMAGE);
        mongoDBContainer.start();
    }

    @AfterAll
    public static void stopMongoDB() {
        mongoDBContainer.stop();
    }

    @BeforeEach
    public void setUp() {
        mongoClient = createMongoClient();
        databaseName = "db" + UUID.randomUUID().toString().replace("-", "");
        collectionName = "collection" + UUID.randomUUID().toString().replace("-", "");
        collection = mongoClient.getDatabase(databaseName).getCollection(collectionName);
    }

    @AfterEach
    public void tearDown() {
        mongoClient.close();
    }

    @Test
    public void changeStreamCursor_hasResumeTokenAfterOneTryNextWithoutEvents_andResumingFromItDeliversLaterInsert() {
        final Document inserted = new Document("name", UUID.randomUUID().toString());
        final BsonDocument resumeToken;

        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = openChangeStream(null)) {
            assertThat(cursor.tryNext(), nullValue());
            resumeToken = cursor.getResumeToken();
            assertThat(resumeToken, notNullValue());
            collection.insertOne(inserted);
        }

        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> resumedCursor = openChangeStream(resumeToken)) {
            final AtomicReference<ChangeStreamDocument<Document>> delivered = new AtomicReference<>();
            await().atMost(Duration.ofSeconds(10)).until(() -> {
                delivered.set(resumedCursor.tryNext());
                return delivered.get() != null;
            });

            assertThat(delivered.get().getFullDocument().get("name"), equalTo(inserted.get("name")));
        }
    }

    @Test
    public void changeStreamCursor_tryNextReturnsInsertedEvent_andHasResumeToken() {
        final Document inserted = new Document("name", UUID.randomUUID().toString());

        try (MongoChangeStreamCursor<ChangeStreamDocument<Document>> cursor = openChangeStream(null)) {
            collection.insertOne(inserted);
            final AtomicReference<ChangeStreamDocument<Document>> delivered = new AtomicReference<>();
            await().atMost(Duration.ofSeconds(10)).until(() -> {
                delivered.set(cursor.tryNext());
                return delivered.get() != null;
            });

            assertThat(delivered.get().getFullDocument().get("name"), equalTo(inserted.get("name")));
            assertThat(cursor.getResumeToken(), notNullValue());
        }
    }

    @Test
    public void processStream_newStream_checkpointsResumeTokenBeforeMarkingStreamStarted() {
        final DataStreamPartitionCheckpoint partitionCheckpoint = mock(DataStreamPartitionCheckpoint.class);
        final StreamWorker streamWorker = createStreamWorker(partitionCheckpoint);
        final ExecutorService executorService = runProcessStream(streamWorker, partitionCheckpoint);

        try {
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> verify(partitionCheckpoint).markStreamStarted());

            final ArgumentCaptor<String> resumeToken = ArgumentCaptor.forClass(String.class);
            final InOrder inOrder = inOrder(partitionCheckpoint);
            inOrder.verify(partitionCheckpoint).checkpoint(resumeToken.capture(), eq(0L));
            inOrder.verify(partitionCheckpoint).markStreamStarted();
            assertThat(resumeToken.getValue(), notNullValue());
        } finally {
            streamWorker.stop();
            executorService.shutdownNow();
        }
    }

    @Test
    public void processStream_newStreamWithoutEvents_periodicCheckpointNeverWritesNullResumeToken() {
        final DataStreamPartitionCheckpoint partitionCheckpoint = mock(DataStreamPartitionCheckpoint.class);
        final StreamWorker streamWorker = createStreamWorker(partitionCheckpoint);
        final ExecutorService executorService = runProcessStream(streamWorker, partitionCheckpoint);

        try {
            final ArgumentCaptor<String> resumeTokens = ArgumentCaptor.forClass(String.class);
            await().atMost(PERIODIC_CHECKPOINT_TIMEOUT).untilAsserted(() ->
                    verify(partitionCheckpoint, atLeast(2)).checkpoint(any(), anyLong()));

            verify(partitionCheckpoint, atLeast(2)).checkpoint(resumeTokens.capture(), anyLong());
            assertThat(resumeTokens.getAllValues().stream().allMatch(token -> token != null), equalTo(true));
        } finally {
            streamWorker.stop();
            executorService.shutdownNow();
        }
    }

    private MongoChangeStreamCursor<ChangeStreamDocument<Document>> openChangeStream(final BsonDocument resumeToken) {
        final var changeStream = collection
                .watch(List.of(Aggregates.project(Projections.exclude("updateDescription"))))
                .fullDocument(FullDocument.UPDATE_LOOKUP);
        if (resumeToken == null) {
            return changeStream.cursor();
        }
        return changeStream.resumeAfter(resumeToken).cursor();
    }

    private MongoClient createMongoClient() {
        return MongoClients.create(mongoDBContainer.getConnectionString() + "/?directConnection=true");
    }

    private StreamWorker createStreamWorker(final DataStreamPartitionCheckpoint partitionCheckpoint) {
        final MongoDBSourceConfig sourceConfig = mock(MongoDBSourceConfig.class);
        when(sourceConfig.isAcknowledgmentsEnabled()).thenReturn(false);
        final DocumentDBSourceAggregateMetrics aggregateMetrics = mock(DocumentDBSourceAggregateMetrics.class);
        when(aggregateMetrics.getStreamApiInvocations()).thenReturn(mock(Counter.class));
        return new StreamWorker(mock(RecordBufferWriter.class), mock(PartitionKeyRecordConverter.class), sourceConfig,
                mock(StreamAcknowledgementManager.class), partitionCheckpoint, mock(PluginMetrics.class),
                1, CHECKPOINT_INTERVAL_MILLIS, 10_000, 1_000, aggregateMetrics);
    }

    private ExecutorService runProcessStream(final StreamWorker streamWorker, final DataStreamPartitionCheckpoint partitionCheckpoint) {
        final String streamCollection = databaseName + "." + collectionName;
        final StreamProgressState progressState = new StreamProgressState();
        progressState.setWaitForExport(false);
        final StreamPartition streamPartition = new StreamPartition(streamCollection, progressState);
        final S3PartitionStatus s3PartitionStatus = new S3PartitionStatus(List.of(UUID.randomUUID().toString()));
        when(partitionCheckpoint.getGlobalS3FolderCreationStatus(streamCollection)).thenReturn(Optional.of(s3PartitionStatus));

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() -> {
            try (MockedStatic<MongoDBConnection> connection = mockStatic(MongoDBConnection.class)) {
                connection.when(() -> MongoDBConnection.getMongoClient(any(MongoDBSourceConfig.class)))
                        .thenAnswer(invocation -> createMongoClient());
                streamWorker.processStream(streamPartition);
            }
        });
        return executorService;
    }
}
