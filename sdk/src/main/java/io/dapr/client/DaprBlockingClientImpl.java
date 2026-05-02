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
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * Package-private implementation of {@link DaprBlockingClient} that delegates to a {@link DaprClient}.
 */
final class DaprBlockingClientImpl implements DaprBlockingClient {

  private final DaprClient delegate;

  DaprBlockingClientImpl(DaprClient delegate) {
    this.delegate = delegate;
  }

  /**
   * Bridge Mono&lt;T&gt; → T via CompletableFuture.get().
   * Uses toFuture().get() rather than block() because CompletableFuture.complete()
   * uses CAS with no synchronized in the hot path — neither the calling virtual thread
   * nor the gRPC delivery thread risks carrier pinning (JDK &lt; 24 synchronized pins carriers).
   * Mono.block()'s internal BlockingSingleSubscriber declares onNext/onComplete/onError
   * as synchronized, which can briefly pin the gRPC worker's carrier under high concurrency.
   */
  private static <T> T await(Mono<T> mono) throws Exception {
    try {
      return mono.toFuture().get();
    } catch (ExecutionException e) {
      Throwable cause = e.getCause();
      if (cause instanceof Exception ex) {
        throw ex;
      }
      if (cause != null) {
        throw new RuntimeException(cause);
      }
      throw e;
    } catch (InterruptedException e) {
      // Restore the interrupt flag before re-throwing.
      // CompletableFuture.get() clears the interrupt flag when throwing InterruptedException,
      // losing the cooperative-cancellation signal to any subsequent Thread.isInterrupted()
      // check. Restoring it here preserves the signal for callers that check it.
      Thread.currentThread().interrupt();
      throw e;
    }
  }

  @Override
  public DaprClient asReactive() {
    return delegate;
  }

  @Override
  public void close() throws Exception {
    delegate.close();
  }

  @Override
  public void waitForSidecar(int timeoutInMilliseconds) throws Exception {
    await(delegate.waitForSidecar(timeoutInMilliseconds));
  }

  @Override
  public void shutdown() throws Exception {
    await(delegate.shutdown());
  }

  @Override
  public DaprMetadata getMetadata() throws Exception {
    return await(delegate.getMetadata());
  }

  // -------------------------------------------------------------------------
  // Publish event
  // -------------------------------------------------------------------------

  @Override
  public void publishEvent(String pubsubName, String topicName, Object data) throws Exception {
    await(delegate.publishEvent(pubsubName, topicName, data));
  }

  @Override
  public void publishEvent(String pubsubName, String topicName, Object data,
                           Map<String, String> metadata) throws Exception {
    await(delegate.publishEvent(pubsubName, topicName, data, metadata));
  }

  @Override
  public void publishEvent(PublishEventRequest request) throws Exception {
    await(delegate.publishEvent(request));
  }

  // -------------------------------------------------------------------------
  // Publish multiple events (bulk)
  // -------------------------------------------------------------------------

  @Override
  public <T> BulkPublishResponse<T> publishEvents(BulkPublishRequest<T> request) throws Exception {
    return await(delegate.publishEvents(request));
  }

  @Override
  public <T> BulkPublishResponse<T> publishEvents(String pubsubName, String topicName, String contentType,
                                                   List<T> events) throws Exception {
    return await(delegate.publishEvents(pubsubName, topicName, contentType, events));
  }

  @Override
  @SuppressWarnings("unchecked")
  public <T> BulkPublishResponse<T> publishEvents(String pubsubName, String topicName, String contentType,
                                                   T... events) throws Exception {
    return await(delegate.publishEvents(pubsubName, topicName, contentType, events));
  }

  @Override
  public <T> BulkPublishResponse<T> publishEvents(String pubsubName, String topicName, String contentType,
                                                   Map<String, String> requestMetadata,
                                                   List<T> events) throws Exception {
    return await(delegate.publishEvents(pubsubName, topicName, contentType, requestMetadata, events));
  }

  @Override
  @SuppressWarnings("unchecked")
  public <T> BulkPublishResponse<T> publishEvents(String pubsubName, String topicName, String contentType,
                                                   Map<String, String> requestMetadata,
                                                   T... events) throws Exception {
    return await(delegate.publishEvents(pubsubName, topicName, contentType, requestMetadata, events));
  }

  // -------------------------------------------------------------------------
  // Invoke binding
  // -------------------------------------------------------------------------

  @Override
  public void invokeBinding(String bindingName, String operation, Object data) throws Exception {
    await(delegate.invokeBinding(bindingName, operation, data));
  }

  @Override
  public byte[] invokeBinding(String bindingName, String operation, byte[] data,
                              Map<String, String> metadata) throws Exception {
    return await(delegate.invokeBinding(bindingName, operation, data, metadata));
  }

  @Override
  public <T> T invokeBinding(String bindingName, String operation, Object data, TypeRef<T> type) throws Exception {
    return await(delegate.invokeBinding(bindingName, operation, data, type));
  }

  @Override
  public <T> T invokeBinding(String bindingName, String operation, Object data, Class<T> clazz) throws Exception {
    return await(delegate.invokeBinding(bindingName, operation, data, clazz));
  }

  @Override
  public <T> T invokeBinding(String bindingName, String operation, Object data, Map<String, String> metadata,
                             TypeRef<T> type) throws Exception {
    return await(delegate.invokeBinding(bindingName, operation, data, metadata, type));
  }

  @Override
  public <T> T invokeBinding(String bindingName, String operation, Object data, Map<String, String> metadata,
                             Class<T> clazz) throws Exception {
    return await(delegate.invokeBinding(bindingName, operation, data, metadata, clazz));
  }

  @Override
  public void invokeBinding(InvokeBindingRequest request) throws Exception {
    await(delegate.invokeBinding(request));
  }

  @Override
  public <T> T invokeBinding(InvokeBindingRequest request, TypeRef<T> type) throws Exception {
    return await(delegate.invokeBinding(request, type));
  }

  // -------------------------------------------------------------------------
  // State
  // -------------------------------------------------------------------------

  @Override
  public <T> State<T> getState(String storeName, State<T> state, TypeRef<T> type) throws Exception {
    return await(delegate.getState(storeName, state, type));
  }

  @Override
  public <T> State<T> getState(String storeName, State<T> state, Class<T> clazz) throws Exception {
    return await(delegate.getState(storeName, state, clazz));
  }

  @Override
  public <T> State<T> getState(String storeName, String key, TypeRef<T> type) throws Exception {
    return await(delegate.getState(storeName, key, type));
  }

  @Override
  public <T> State<T> getState(String storeName, String key, Class<T> clazz) throws Exception {
    return await(delegate.getState(storeName, key, clazz));
  }

  @Override
  public <T> State<T> getState(String storeName, String key, StateOptions options,
                               TypeRef<T> type) throws Exception {
    return await(delegate.getState(storeName, key, options, type));
  }

  @Override
  public <T> State<T> getState(String storeName, String key, StateOptions options,
                               Class<T> clazz) throws Exception {
    return await(delegate.getState(storeName, key, options, clazz));
  }

  @Override
  public <T> State<T> getState(GetStateRequest request, TypeRef<T> type) throws Exception {
    return await(delegate.getState(request, type));
  }

  @Override
  public <T> List<State<T>> getBulkState(String storeName, List<String> keys, TypeRef<T> type) throws Exception {
    return await(delegate.getBulkState(storeName, keys, type));
  }

  @Override
  public <T> List<State<T>> getBulkState(String storeName, List<String> keys, Class<T> clazz) throws Exception {
    return await(delegate.getBulkState(storeName, keys, clazz));
  }

  @Override
  public <T> List<State<T>> getBulkState(GetBulkStateRequest request, TypeRef<T> type) throws Exception {
    return await(delegate.getBulkState(request, type));
  }

  @Override
  public void saveBulkState(String storeName, List<State<?>> states) throws Exception {
    await(delegate.saveBulkState(storeName, states));
  }

  @Override
  public void saveBulkState(SaveStateRequest request) throws Exception {
    await(delegate.saveBulkState(request));
  }

  @Override
  public void saveState(String storeName, String key, Object value) throws Exception {
    await(delegate.saveState(storeName, key, value));
  }

  @Override
  public void saveState(String storeName, String key, String etag, Object value,
                        StateOptions options) throws Exception {
    await(delegate.saveState(storeName, key, etag, value, options));
  }

  @Override
  public void saveState(String storeName, String key, String etag, Object value, Map<String, String> meta,
                        StateOptions options) throws Exception {
    await(delegate.saveState(storeName, key, etag, value, meta, options));
  }

  @Override
  public void deleteState(String storeName, String key) throws Exception {
    await(delegate.deleteState(storeName, key));
  }

  @Override
  public void deleteState(String storeName, String key, String etag, StateOptions options) throws Exception {
    await(delegate.deleteState(storeName, key, etag, options));
  }

  @Override
  public void deleteState(DeleteStateRequest request) throws Exception {
    await(delegate.deleteState(request));
  }

  @Override
  public void executeStateTransaction(String storeName,
                                      List<TransactionalStateOperation<?>> operations) throws Exception {
    await(delegate.executeStateTransaction(storeName, operations));
  }

  @Override
  public void executeStateTransaction(ExecuteStateTransactionRequest request) throws Exception {
    await(delegate.executeStateTransaction(request));
  }

  // -------------------------------------------------------------------------
  // Secrets
  // -------------------------------------------------------------------------

  @Override
  public Map<String, String> getSecret(String storeName, String secretName,
                                       Map<String, String> metadata) throws Exception {
    return await(delegate.getSecret(storeName, secretName, metadata));
  }

  @Override
  public Map<String, String> getSecret(String storeName, String secretName) throws Exception {
    return await(delegate.getSecret(storeName, secretName));
  }

  @Override
  public Map<String, String> getSecret(GetSecretRequest request) throws Exception {
    return await(delegate.getSecret(request));
  }

  @Override
  public Map<String, Map<String, String>> getBulkSecret(String storeName) throws Exception {
    return await(delegate.getBulkSecret(storeName));
  }

  @Override
  public Map<String, Map<String, String>> getBulkSecret(String storeName,
                                                        Map<String, String> metadata) throws Exception {
    return await(delegate.getBulkSecret(storeName, metadata));
  }

  @Override
  public Map<String, Map<String, String>> getBulkSecret(GetBulkSecretRequest request) throws Exception {
    return await(delegate.getBulkSecret(request));
  }

  // -------------------------------------------------------------------------
  // Configuration
  // -------------------------------------------------------------------------

  @Override
  public ConfigurationItem getConfiguration(String storeName, String key) throws Exception {
    return await(delegate.getConfiguration(storeName, key));
  }

  @Override
  public ConfigurationItem getConfiguration(String storeName, String key,
                                            Map<String, String> metadata) throws Exception {
    return await(delegate.getConfiguration(storeName, key, metadata));
  }

  @Override
  public Map<String, ConfigurationItem> getConfiguration(String storeName, String... keys) throws Exception {
    return await(delegate.getConfiguration(storeName, keys));
  }

  @Override
  public Map<String, ConfigurationItem> getConfiguration(String storeName, List<String> keys,
                                                         Map<String, String> metadata) throws Exception {
    return await(delegate.getConfiguration(storeName, keys, metadata));
  }

  @Override
  public Map<String, ConfigurationItem> getConfiguration(GetConfigurationRequest request) throws Exception {
    return await(delegate.getConfiguration(request));
  }

  // -------------------------------------------------------------------------
  // Jobs
  // -------------------------------------------------------------------------

  @Override
  public void scheduleJob(ScheduleJobRequest scheduleJobRequest) throws Exception {
    await(delegate.scheduleJob(scheduleJobRequest));
  }

  @Override
  public GetJobResponse getJob(GetJobRequest getJobRequest) throws Exception {
    return await(delegate.getJob(getJobRequest));
  }

  @Override
  public void deleteJob(DeleteJobRequest deleteJobRequest) throws Exception {
    await(delegate.deleteJob(deleteJobRequest));
  }
}
