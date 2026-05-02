/*
 * Copyright 2024 The Dapr Authors
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *     http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
limitations under the License.
*/

package io.dapr.client;

import io.dapr.client.domain.BulkPublishRequest;
import io.dapr.client.domain.BulkPublishResponse;
import io.dapr.client.domain.ConfigurationItem;
import io.dapr.client.domain.DaprMetadata;
import io.dapr.client.domain.DeleteJobRequest;
import io.dapr.client.domain.DeleteStateRequest;
import io.dapr.client.domain.ExecuteStateTransactionRequest;
import io.dapr.client.domain.GetBulkSecretRequest;
import io.dapr.client.domain.GetBulkStateRequest;
import io.dapr.client.domain.GetConfigurationRequest;
import io.dapr.client.domain.GetJobRequest;
import io.dapr.client.domain.GetJobResponse;
import io.dapr.client.domain.GetSecretRequest;
import io.dapr.client.domain.GetStateRequest;
import io.dapr.client.domain.InvokeBindingRequest;
import io.dapr.client.domain.PublishEventRequest;
import io.dapr.client.domain.SaveStateRequest;
import io.dapr.client.domain.ScheduleJobRequest;
import io.dapr.client.domain.State;
import io.dapr.client.domain.StateOptions;
import io.dapr.client.domain.TransactionalStateOperation;
import io.dapr.utils.TypeRef;

import java.util.List;
import java.util.Map;

/**
 * Blocking (synchronous) companion to {@link DaprClient}, designed for use with Java 21+ virtual threads.
 *
 * <h2>Virtual thread semantics</h2>
 * <p>On a virtual thread, each call parks the VT — freeing the carrier platform thread — via
 * {@link java.util.concurrent.CompletableFuture#get()}.  The carrier is returned to the pool for other
 * virtual threads to run on while the Dapr sidecar I/O is in flight.  The platform thread pool is therefore
 * not exhausted by concurrent Dapr calls, making this client suitable for high-concurrency workloads.</p>
 *
 * <p>On a platform thread the calls block normally — correctness is unaffected, though the platform thread
 * is held for the duration of each call.</p>
 *
 * <h2>Why CompletableFuture instead of Mono.block()</h2>
 * <p>{@code Mono.block()}'s internal {@code BlockingSingleSubscriber} declares {@code onNext},
 * {@code onComplete}, and {@code onError} as {@code synchronized}, which can briefly pin the gRPC
 * delivery thread's carrier under high concurrency on JDK &lt; 24.  The implementation here uses
 * {@code Mono.toFuture().get()} instead: {@code CompletableFuture.complete()} uses a CAS-based
 * state machine with no {@code synchronized} in the hot path, so neither the calling virtual thread
 * nor the gRPC delivery thread risks carrier pinning.</p>
 *
 * <h2>Obtaining an instance</h2>
 * <pre>{@code
 * DaprBlockingClient client = new DaprClientBuilder().buildBlocking();
 * }</pre>
 *
 * <h2>Usage example (virtual thread, try-with-resources)</h2>
 * <pre>{@code
 * Thread.ofVirtual().start(() -> {
 *     try (DaprBlockingClient client = new DaprClientBuilder().buildBlocking()) {
 *         client.publishEvent("pubsub", "my-topic", "hello");
 *         State<String> s = client.getState("statestore", "my-key", String.class);
 *         System.out.println(s.getValue());
 *     } catch (Exception e) {
 *         e.printStackTrace();
 *     }
 * });
 * }</pre>
 *
 * <h2>Framework integration</h2>
 * <ul>
 *   <li><b>Spring Boot 3.2+</b> — set {@code spring.threads.virtual.enabled=true}; Spring will run
 *       request handlers on virtual threads automatically.</li>
 *   <li><b>Quarkus</b> — annotate your REST endpoint with {@code @RunOnVirtualThread}.</li>
 *   <li><b>Helidon 4</b> — virtual threads are the default; no configuration required.</li>
 * </ul>
 *
 * @see DaprClient
 * @see DaprClientBuilder#buildBlocking()
 */
public interface DaprBlockingClient extends AutoCloseable {

  /**
   * Returns the reactive {@link DaprClient} underlying this blocking client.
   * Use when you need a Mono/Flux API for a specific operation not covered here.
   *
   * @return the underlying reactive {@link DaprClient}.
   */
  DaprClient asReactive();

  /**
   * Waits for the sidecar, giving up after timeout.
   *
   * @param timeoutInMilliseconds Timeout in milliseconds to wait for sidecar.
   * @throws Exception if the wait fails or times out.
   */
  void waitForSidecar(int timeoutInMilliseconds) throws Exception;

  /**
   * Gracefully shutdown the Dapr runtime.
   *
   * @throws Exception if the shutdown fails.
   */
  void shutdown() throws Exception;

  /**
   * Fetches Dapr Metadata from the metadata endpoint.
   *
   * @return {@link DaprMetadata} containing Dapr Metadata from the metadata endpoint.
   * @throws Exception if the metadata fetch fails.
   */
  DaprMetadata getMetadata() throws Exception;

  // -------------------------------------------------------------------------
  // Publish event
  // -------------------------------------------------------------------------

  /**
   * Publish an event.
   *
   * @param pubsubName the pubsub name we will publish the event to.
   * @param topicName  the topic where the event will be published.
   * @param data       the event's data to be published; use {@code byte[]} to skip serialization.
   * @throws Exception if publishing fails.
   */
  void publishEvent(String pubsubName, String topicName, Object data) throws Exception;

  /**
   * Publish an event.
   *
   * @param pubsubName the pubsub name we will publish the event to.
   * @param topicName  the topic where the event will be published.
   * @param data       the event's data to be published; use {@code byte[]} to skip serialization.
   * @param metadata   The metadata for the published event.
   * @throws Exception if publishing fails.
   */
  void publishEvent(String pubsubName, String topicName, Object data,
                    Map<String, String> metadata) throws Exception;

  /**
   * Publish an event.
   *
   * @param request the request for the publish event.
   * @throws Exception if publishing fails.
   */
  void publishEvent(PublishEventRequest request) throws Exception;

  // -------------------------------------------------------------------------
  // Publish multiple events (bulk)
  // -------------------------------------------------------------------------

  /**
   * Publish multiple events to Dapr in a single request.
   *
   * @param request {@link BulkPublishRequest} object.
   * @param <T>     The type of events to publish in the call.
   * @return A {@link BulkPublishResponse} object.
   * @throws Exception if publishing fails.
   */
  <T> BulkPublishResponse<T> publishEvents(BulkPublishRequest<T> request) throws Exception;

  /**
   * Publish multiple events to Dapr in a single request.
   *
   * @param pubsubName  the pubsub name we will publish the event to.
   * @param topicName   the topic where the events will be published.
   * @param contentType the content type of the event; use Mime-based types.
   * @param events      the {@link List} of events to be published.
   * @param <T>         The type of the events to publish in the call.
   * @return the {@link BulkPublishResponse} containing publish status of each event.
   * @throws Exception if publishing fails.
   */
  <T> BulkPublishResponse<T> publishEvents(String pubsubName, String topicName, String contentType,
                                           List<T> events) throws Exception;

  /**
   * Publish multiple events to Dapr in a single request.
   *
   * @param pubsubName  the pubsub name we will publish the event to.
   * @param topicName   the topic where the events will be published.
   * @param contentType the content type of the event; use Mime-based types.
   * @param events      varargs of events to be published.
   * @param <T>         The type of the events to publish in the call.
   * @return the {@link BulkPublishResponse} containing publish status of each event.
   * @throws Exception if publishing fails.
   */
  <T> BulkPublishResponse<T> publishEvents(String pubsubName, String topicName, String contentType,
                                           T... events) throws Exception;

  /**
   * Publish multiple events to Dapr in a single request.
   *
   * @param pubsubName      the pubsub name we will publish the event to.
   * @param topicName       the topic where the events will be published.
   * @param contentType     the content type of the event; use Mime-based types.
   * @param requestMetadata the metadata to be set at the request level.
   * @param events          the {@link List} of events to be published.
   * @param <T>             The type of the events to publish in the call.
   * @return the {@link BulkPublishResponse} containing publish status of each event.
   * @throws Exception if publishing fails.
   */
  <T> BulkPublishResponse<T> publishEvents(String pubsubName, String topicName, String contentType,
                                           Map<String, String> requestMetadata, List<T> events) throws Exception;

  /**
   * Publish multiple events to Dapr in a single request.
   *
   * @param pubsubName      the pubsub name we will publish the event to.
   * @param topicName       the topic where the events will be published.
   * @param contentType     the content type of the event; use Mime-based types.
   * @param requestMetadata the metadata to be set at the request level.
   * @param events          varargs of events to be published.
   * @param <T>             The type of the events to publish in the call.
   * @return the {@link BulkPublishResponse} containing publish status of each event.
   * @throws Exception if publishing fails.
   */
  <T> BulkPublishResponse<T> publishEvents(String pubsubName, String topicName, String contentType,
                                           Map<String, String> requestMetadata, T... events) throws Exception;

  // -------------------------------------------------------------------------
  // Invoke binding
  // -------------------------------------------------------------------------

  /**
   * Invokes a Binding operation.
   *
   * @param bindingName The binding name to call.
   * @param operation   The operation to be performed by the binding request processor.
   * @param data        The data to be processed; use {@code byte[]} to skip serialization.
   * @throws Exception if the binding invocation fails.
   */
  void invokeBinding(String bindingName, String operation, Object data) throws Exception;

  /**
   * Invokes a Binding operation, skipping serialization.
   *
   * @param bindingName The name of the binding to call.
   * @param operation   The operation to be performed by the binding request processor.
   * @param data        The data to be processed, skipping serialization.
   * @param metadata    The metadata map.
   * @return a byte array result.
   * @throws Exception if the binding invocation fails.
   */
  byte[] invokeBinding(String bindingName, String operation, byte[] data,
                       Map<String, String> metadata) throws Exception;

  /**
   * Invokes a Binding operation.
   *
   * @param bindingName The name of the binding to call.
   * @param operation   The operation to be performed by the binding request processor.
   * @param data        The data to be processed; use {@code byte[]} to skip serialization.
   * @param type        The type being returned.
   * @param <T>         The type of the return.
   * @return the result of the binding invocation.
   * @throws Exception if the binding invocation fails.
   */
  <T> T invokeBinding(String bindingName, String operation, Object data, TypeRef<T> type) throws Exception;

  /**
   * Invokes a Binding operation.
   *
   * @param bindingName The name of the binding to call.
   * @param operation   The operation to be performed by the binding request processor.
   * @param data        The data to be processed; use {@code byte[]} to skip serialization.
   * @param clazz       The type being returned.
   * @param <T>         The type of the return.
   * @return the result of the binding invocation.
   * @throws Exception if the binding invocation fails.
   */
  <T> T invokeBinding(String bindingName, String operation, Object data, Class<T> clazz) throws Exception;

  /**
   * Invokes a Binding operation.
   *
   * @param bindingName The name of the binding to call.
   * @param operation   The operation to be performed by the binding request processor.
   * @param data        The data to be processed; use {@code byte[]} to skip serialization.
   * @param metadata    The metadata map.
   * @param type        The type being returned.
   * @param <T>         The type of the return.
   * @return the result of the binding invocation.
   * @throws Exception if the binding invocation fails.
   */
  <T> T invokeBinding(String bindingName, String operation, Object data, Map<String, String> metadata,
                      TypeRef<T> type) throws Exception;

  /**
   * Invokes a Binding operation.
   *
   * @param bindingName The name of the binding to call.
   * @param operation   The operation to be performed by the binding request processor.
   * @param data        The data to be processed; use {@code byte[]} to skip serialization.
   * @param metadata    The metadata map.
   * @param clazz       The type being returned.
   * @param <T>         The type of the return.
   * @return the result of the binding invocation.
   * @throws Exception if the binding invocation fails.
   */
  <T> T invokeBinding(String bindingName, String operation, Object data, Map<String, String> metadata,
                      Class<T> clazz) throws Exception;

  /**
   * Invokes a Binding operation.
   *
   * @param request The binding invocation request.
   * @throws Exception if the binding invocation fails.
   */
  void invokeBinding(InvokeBindingRequest request) throws Exception;

  /**
   * Invokes a Binding operation.
   *
   * @param request The binding invocation request.
   * @param type    The type being returned.
   * @param <T>     The type of the return.
   * @return the result of the binding invocation.
   * @throws Exception if the binding invocation fails.
   */
  <T> T invokeBinding(InvokeBindingRequest request, TypeRef<T> type) throws Exception;

  // -------------------------------------------------------------------------
  // State
  // -------------------------------------------------------------------------

  /**
   * Retrieve a State based on its key.
   *
   * @param storeName The name of the state store.
   * @param state     State to be re-retrieved.
   * @param type      The type of State needed as return.
   * @param <T>       The type of the return.
   * @return The requested State.
   * @throws Exception if the state retrieval fails.
   */
  <T> State<T> getState(String storeName, State<T> state, TypeRef<T> type) throws Exception;

  /**
   * Retrieve a State based on its key.
   *
   * @param storeName The name of the state store.
   * @param state     State to be re-retrieved.
   * @param clazz     The type of State needed as return.
   * @param <T>       The type of the return.
   * @return The requested State.
   * @throws Exception if the state retrieval fails.
   */
  <T> State<T> getState(String storeName, State<T> state, Class<T> clazz) throws Exception;

  /**
   * Retrieve a State based on its key.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the State to be retrieved.
   * @param type      The type of State needed as return.
   * @param <T>       The type of the return.
   * @return The requested State.
   * @throws Exception if the state retrieval fails.
   */
  <T> State<T> getState(String storeName, String key, TypeRef<T> type) throws Exception;

  /**
   * Retrieve a State based on its key.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the State to be retrieved.
   * @param clazz     The type of State needed as return.
   * @param <T>       The type of the return.
   * @return The requested State.
   * @throws Exception if the state retrieval fails.
   */
  <T> State<T> getState(String storeName, String key, Class<T> clazz) throws Exception;

  /**
   * Retrieve a State based on its key.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the State to be retrieved.
   * @param options   Optional settings for retrieve operation.
   * @param type      The Type of State needed as return.
   * @param <T>       The Type of the return.
   * @return The requested State.
   * @throws Exception if the state retrieval fails.
   */
  <T> State<T> getState(String storeName, String key, StateOptions options, TypeRef<T> type) throws Exception;

  /**
   * Retrieve a State based on its key.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the State to be retrieved.
   * @param options   Optional settings for retrieve operation.
   * @param clazz     The Type of State needed as return.
   * @param <T>       The Type of the return.
   * @return The requested State.
   * @throws Exception if the state retrieval fails.
   */
  <T> State<T> getState(String storeName, String key, StateOptions options, Class<T> clazz) throws Exception;

  /**
   * Retrieve a State based on its key.
   *
   * @param request The request to get state.
   * @param type    The Type of State needed as return.
   * @param <T>     The Type of the return.
   * @return The requested State.
   * @throws Exception if the state retrieval fails.
   */
  <T> State<T> getState(GetStateRequest request, TypeRef<T> type) throws Exception;

  /**
   * Retrieve bulk States based on their keys.
   *
   * @param storeName The name of the state store.
   * @param keys      The keys of the States to be retrieved.
   * @param type      The type of State needed as return.
   * @param <T>       The type of the return.
   * @return The requested list of States.
   * @throws Exception if the bulk state retrieval fails.
   */
  <T> List<State<T>> getBulkState(String storeName, List<String> keys, TypeRef<T> type) throws Exception;

  /**
   * Retrieve bulk States based on their keys.
   *
   * @param storeName The name of the state store.
   * @param keys      The keys of the States to be retrieved.
   * @param clazz     The type of State needed as return.
   * @param <T>       The type of the return.
   * @return The requested list of States.
   * @throws Exception if the bulk state retrieval fails.
   */
  <T> List<State<T>> getBulkState(String storeName, List<String> keys, Class<T> clazz) throws Exception;

  /**
   * Retrieve bulk States based on their keys.
   *
   * @param request The request to get state.
   * @param type    The Type of State needed as return.
   * @param <T>     The Type of the return.
   * @return The requested list of States.
   * @throws Exception if the bulk state retrieval fails.
   */
  <T> List<State<T>> getBulkState(GetBulkStateRequest request, TypeRef<T> type) throws Exception;

  /**
   * Save/Update a list of states.
   *
   * @param storeName The name of the state store.
   * @param states    The States to be saved.
   * @throws Exception if saving fails.
   */
  void saveBulkState(String storeName, List<State<?>> states) throws Exception;

  /**
   * Save/Update a list of states.
   *
   * @param request Request to save states.
   * @throws Exception if saving fails.
   */
  void saveBulkState(SaveStateRequest request) throws Exception;

  /**
   * Save/Update a state.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the state.
   * @param value     The value of the state.
   * @throws Exception if saving fails.
   */
  void saveState(String storeName, String key, Object value) throws Exception;

  /**
   * Save/Update a state.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the state.
   * @param etag      The etag to be used.
   * @param value     The value of the state.
   * @param options   The Options to use for each state.
   * @throws Exception if saving fails.
   */
  void saveState(String storeName, String key, String etag, Object value, StateOptions options) throws Exception;

  /**
   * Save/Update a state.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the state.
   * @param etag      The etag to be used.
   * @param value     The value of the state.
   * @param meta      The metadata to be set to the state.
   * @param options   The Options to use for each state.
   * @throws Exception if saving fails.
   */
  void saveState(String storeName, String key, String etag, Object value, Map<String, String> meta,
                 StateOptions options) throws Exception;

  /**
   * Delete a state.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the State to be removed.
   * @throws Exception if deletion fails.
   */
  void deleteState(String storeName, String key) throws Exception;

  /**
   * Delete a state.
   *
   * @param storeName The name of the state store.
   * @param key       The key of the State to be removed.
   * @param etag      Optional etag for conditional delete.
   * @param options   Optional settings for state operation.
   * @throws Exception if deletion fails.
   */
  void deleteState(String storeName, String key, String etag, StateOptions options) throws Exception;

  /**
   * Delete a state.
   *
   * @param request Request to delete a state.
   * @throws Exception if deletion fails.
   */
  void deleteState(DeleteStateRequest request) throws Exception;

  /**
   * Execute a transaction.
   *
   * @param storeName  The name of the state store.
   * @param operations The operations to be performed.
   * @throws Exception if the transaction fails.
   */
  void executeStateTransaction(String storeName, List<TransactionalStateOperation<?>> operations) throws Exception;

  /**
   * Execute a transaction.
   *
   * @param request Request to execute transaction.
   * @throws Exception if the transaction fails.
   */
  void executeStateTransaction(ExecuteStateTransactionRequest request) throws Exception;

  // -------------------------------------------------------------------------
  // Secrets
  // -------------------------------------------------------------------------

  /**
   * Fetches a secret from the configured vault.
   *
   * @param storeName  Name of vault component in Dapr.
   * @param secretName Secret to be fetched.
   * @param metadata   Optional metadata.
   * @return Key-value pairs for the secret.
   * @throws Exception if the secret fetch fails.
   */
  Map<String, String> getSecret(String storeName, String secretName, Map<String, String> metadata) throws Exception;

  /**
   * Fetches a secret from the configured vault.
   *
   * @param storeName  Name of vault component in Dapr.
   * @param secretName Secret to be fetched.
   * @return Key-value pairs for the secret.
   * @throws Exception if the secret fetch fails.
   */
  Map<String, String> getSecret(String storeName, String secretName) throws Exception;

  /**
   * Fetches a secret from the configured vault.
   *
   * @param request Request to fetch secret.
   * @return Key-value pairs for the secret.
   * @throws Exception if the secret fetch fails.
   */
  Map<String, String> getSecret(GetSecretRequest request) throws Exception;

  /**
   * Fetches all secrets from the configured vault.
   *
   * @param storeName Name of vault component in Dapr.
   * @return Key-value pairs for all the secrets in the state store.
   * @throws Exception if the secret fetch fails.
   */
  Map<String, Map<String, String>> getBulkSecret(String storeName) throws Exception;

  /**
   * Fetches all secrets from the configured vault.
   *
   * @param storeName Name of vault component in Dapr.
   * @param metadata  Optional metadata.
   * @return Key-value pairs for all the secrets in the state store.
   * @throws Exception if the secret fetch fails.
   */
  Map<String, Map<String, String>> getBulkSecret(String storeName, Map<String, String> metadata) throws Exception;

  /**
   * Fetches all secrets from the configured vault.
   *
   * @param request Request to fetch secret.
   * @return Key-value pairs for the secret.
   * @throws Exception if the secret fetch fails.
   */
  Map<String, Map<String, String>> getBulkSecret(GetBulkSecretRequest request) throws Exception;

  // -------------------------------------------------------------------------
  // Configuration
  // -------------------------------------------------------------------------

  /**
   * Retrieve a configuration based on a provided key.
   *
   * @param storeName Name of the configuration store.
   * @param key       Key of the configuration item to be retrieved.
   * @return The Configuration Item.
   * @throws Exception if the configuration retrieval fails.
   */
  ConfigurationItem getConfiguration(String storeName, String key) throws Exception;

  /**
   * Retrieve a configuration based on a provided key.
   *
   * @param storeName Name of the configuration store.
   * @param key       Key of the configuration item to be retrieved.
   * @param metadata  Optional metadata.
   * @return The Configuration Item.
   * @throws Exception if the configuration retrieval fails.
   */
  ConfigurationItem getConfiguration(String storeName, String key, Map<String, String> metadata) throws Exception;

  /**
   * Retrieve Map of configurations based on a provided variable number of keys.
   *
   * @param storeName Name of the configuration store.
   * @param keys      Keys of the configurations to be retrieved.
   * @return Map of ConfigurationItems.
   * @throws Exception if the configuration retrieval fails.
   */
  Map<String, ConfigurationItem> getConfiguration(String storeName, String... keys) throws Exception;

  /**
   * Retrieve Map of configurations based on a provided variable number of keys.
   *
   * @param storeName Name of the configuration store.
   * @param keys      Keys of the configurations to be retrieved.
   * @param metadata  Optional metadata.
   * @return Map of ConfigurationItems.
   * @throws Exception if the configuration retrieval fails.
   */
  Map<String, ConfigurationItem> getConfiguration(String storeName, List<String> keys,
                                                  Map<String, String> metadata) throws Exception;

  /**
   * Retrieve Map of configurations based on a provided configuration request object.
   *
   * @param request Request for retrieving Configurations for a list of keys.
   * @return Map of ConfigurationItems.
   * @throws Exception if the configuration retrieval fails.
   */
  Map<String, ConfigurationItem> getConfiguration(GetConfigurationRequest request) throws Exception;

  // -------------------------------------------------------------------------
  // Jobs
  // -------------------------------------------------------------------------

  /**
   * Schedules a job using the provided job request details.
   *
   * @param scheduleJobRequest The request containing the details of the job to schedule.
   * @throws IllegalArgumentException If the request or its required fields like name are null or empty.
   * @throws Exception                if the job scheduling fails.
   */
  void scheduleJob(ScheduleJobRequest scheduleJobRequest) throws Exception;

  /**
   * Retrieves details of a specific job.
   *
   * @param getJobRequest The request containing the job name for which the details are to be fetched.
   * @return The {@link GetJobResponse} containing job details.
   * @throws IllegalArgumentException If the request or its required fields like name are null or empty.
   * @throws Exception                if the job retrieval fails.
   */
  GetJobResponse getJob(GetJobRequest getJobRequest) throws Exception;

  /**
   * Deletes a job based on the given request.
   *
   * @param deleteJobRequest The request containing the job name to be deleted.
   * @throws IllegalArgumentException If the request or its required fields like name are null or empty.
   * @throws Exception                if the job deletion fails.
   */
  void deleteJob(DeleteJobRequest deleteJobRequest) throws Exception;
}
