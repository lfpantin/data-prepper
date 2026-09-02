/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.processor.flatten;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.opensearch.dataprepper.model.event.FieldConflictStrategy;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.JacksonEvent;
import org.opensearch.dataprepper.model.record.Record;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.mockito.Mockito.mock;

class FlattenProcessorConflictStrategyIT {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String TEST_SOURCE = "kv_parsed";
    private static final String TEST_TARGET = "attributes";

    private FlattenProcessor createProcessor(final Map<String, Object> extraSettings) {
        final Map<String, Object> settings = new HashMap<>();
        settings.put("source", TEST_SOURCE);
        settings.put("target", TEST_TARGET);
        settings.putAll(extraSettings);

        final FlattenProcessorConfig config = OBJECT_MAPPER.convertValue(settings, FlattenProcessorConfig.class);
        return new FlattenProcessor(mock(PluginMetrics.class), config, mock(ExpressionEvaluator.class));
    }

    private FlattenProcessor createProcessor(final FieldConflictStrategy strategy) {
        return createProcessor(Map.of("conflict_strategy", strategy.getOptionName()));
    }

    private Record<Event> createEvent(final Map<String, Object> source, final Object existingTarget) {
        final Map<String, Object> data = new HashMap<>();
        data.put(TEST_SOURCE, source);
        if (existingTarget != null) {
            data.put(TEST_TARGET, existingTarget);
        }
        return new Record<>(JacksonEvent.builder()
                .withData(data)
                .withEventType("event")
                .build());
    }

    private Event process(final FlattenProcessor processor, final Record<Event> record) {
        final List<Record<Event>> results =
                (List<Record<Event>>) processor.doExecute(Collections.singletonList(record));
        return results.get(0).getData();
    }

    @Test
    void test_merge_preserve_existing_keys_merges_new_fields_without_overwriting_conflicts() {
        final FlattenProcessor processor = createProcessor(FieldConflictStrategy.MERGE_PRESERVE_EXISTING_KEYS);

        final Map<String, Object> existingTarget = new HashMap<>();
        existingTarget.put("cluster_name", "my-cluster");
        existingTarget.put("method", "POST"); // conflicts with parsed value

        final Event event = process(processor, createEvent(
                Map.of("logtype", "ws:access", "method", "GET", "uri", "/health"), existingTarget));

        // Existing fields preserved (including the conflicting one)
        assertThat(event.get("attributes/cluster_name", Object.class), is("my-cluster"));
        assertThat(event.get("attributes/method", Object.class), is("POST"));
        // New fields merged in
        assertThat(event.get("attributes/logtype", Object.class), is("ws:access"));
        assertThat(event.get("attributes/uri", Object.class), is("/health"));
    }

    @Test
    void test_merge_overwrite_existing_keys_overwrites_conflicting_fields() {
        final FlattenProcessor processor = createProcessor(FieldConflictStrategy.MERGE_OVERWRITE_EXISTING_KEYS);

        final Map<String, Object> existingTarget = new HashMap<>();
        existingTarget.put("cluster_name", "my-cluster");
        existingTarget.put("method", "POST"); // should be overwritten

        final Event event = process(processor, createEvent(
                Map.of("logtype", "ws:access", "method", "GET", "uri", "/health"), existingTarget));

        // Non-conflicting existing field preserved
        assertThat(event.get("attributes/cluster_name", Object.class), is("my-cluster"));
        // Conflicting field overwritten
        assertThat(event.get("attributes/method", Object.class), is("GET"));
        // New fields merged in
        assertThat(event.get("attributes/logtype", Object.class), is("ws:access"));
        assertThat(event.get("attributes/uri", Object.class), is("/health"));
    }

    @Test
    void test_skip_strategy_skips_when_target_exists() {
        final FlattenProcessor processor = createProcessor(FieldConflictStrategy.SKIP);

        final Map<String, Object> existingTarget = new HashMap<>();
        existingTarget.put("cluster_name", "my-cluster");

        final Event event = process(processor, createEvent(
                Map.of("logtype", "ws:access", "method", "GET"), existingTarget));

        assertThat(event.get("attributes/cluster_name", Object.class), is("my-cluster"));
        assertThat(event.containsKey("attributes/logtype"), is(false));
        assertThat(event.containsKey("attributes/method"), is(false));
    }

    @Test
    void test_overwrite_strategy_replaces_entire_target() {
        final FlattenProcessor processor = createProcessor(FieldConflictStrategy.OVERWRITE);

        final Map<String, Object> existingTarget = new HashMap<>();
        existingTarget.put("cluster_name", "my-cluster");
        existingTarget.put("obs_body_length", 42);

        final Event event = process(processor, createEvent(
                Map.of("logtype", "ws:access", "method", "GET"), existingTarget));

        // Entire target replaced - existing fields lost
        assertThat(event.containsKey("attributes/cluster_name"), is(false));
        assertThat(event.containsKey("attributes/obs_body_length"), is(false));
        // New flattened fields present
        assertThat(event.get("attributes/logtype", Object.class), is("ws:access"));
        assertThat(event.get("attributes/method", Object.class), is("GET"));
    }

    @Test
    void test_default_strategy_replaces_entire_target() {
        // No conflict_strategy set -> defaults to overwrite (historical behavior).
        final FlattenProcessor processor = createProcessor(Collections.emptyMap());

        final Map<String, Object> existingTarget = new HashMap<>();
        existingTarget.put("cluster_name", "my-cluster");

        final Event event = process(processor, createEvent(
                Map.of("logtype", "ws:access"), existingTarget));

        assertThat(event.containsKey("attributes/cluster_name"), is(false));
        assertThat(event.get("attributes/logtype", Object.class), is("ws:access"));
    }

    @Test
    void test_target_does_not_exist_creates_it_regardless_of_strategy() {
        final FlattenProcessor processor = createProcessor(FieldConflictStrategy.MERGE_PRESERVE_EXISTING_KEYS);

        final Event event = process(processor, createEvent(
                Map.of("key1", "value1", "key2", "value2"), null));

        assertThat(event.get("attributes/key1", Object.class), is("value1"));
        assertThat(event.get("attributes/key2", Object.class), is("value2"));
    }

    @Test
    void test_merge_preserve_on_non_map_target_skips_write() {
        final FlattenProcessor processor = createProcessor(FieldConflictStrategy.MERGE_PRESERVE_EXISTING_KEYS);

        final Event event = process(processor, createEvent(
                Map.of("key1", "value1"), "a plain string"));

        assertThat(event.get(TEST_TARGET, Object.class), equalTo("a plain string"));
    }

    @Test
    void test_merge_overwrite_on_non_map_target_replaces_with_flattened_map() {
        final FlattenProcessor processor = createProcessor(FieldConflictStrategy.MERGE_OVERWRITE_EXISTING_KEYS);

        final Event event = process(processor, createEvent(
                Map.of("key1", "value1", "key2", "value2"), "a plain string"));

        assertThat(event.get("attributes/key1", Object.class), is("value1"));
        assertThat(event.get("attributes/key2", Object.class), is("value2"));
    }
}
