/*
 * Copyright 2026 The Strands Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.async.strands;

import com.google.errorprone.annotations.ThreadSafe;
import org.jspecify.annotations.Nullable;

/**
 * An immediate-terminal {@link Strand} already completed in {@link State#SUCCEEDED} or {@link
 * State#FAILED}.
 */
@ThreadSafe
final class ImmediateStrand<T extends @Nullable Object> extends AbstractStrand<T> {

  @SuppressWarnings("ThreadSafe") // Result reference is safely published via final field.
  private final Result<T> result;

  static <T extends @Nullable Object> ImmediateStrand<T> succeeded(Scope scope, T value) {
    return create(scope, Result.ofValue(value));
  }

  static <T extends @Nullable Object> ImmediateStrand<T> failed(Scope scope, Throwable failure) {
    return create(scope, Result.ofFailure(Exceptions.unwrap(failure)));
  }

  private static <T extends @Nullable Object> ImmediateStrand<T> create(
      Scope scope, Result<T> result) {
    ImmediateStrand<T> strand = new ImmediateStrand<>(scope, result);
    scope.registerOwnedStrand(strand);
    ExecutionContext ctx = scope.context();
    ctx.fireStrandCreateEvent();
    ctx.fireStrandCompleteEvent(
        EventListener.UNTIMED_NANOS, result.isOk() ? State.SUCCEEDED : State.FAILED);
    return strand;
  }

  private ImmediateStrand(Scope scope, Result<T> result) {
    super(
        scope,
        ScopeExitPolicy.UNASSIGNED,
        /* uniformlyUndelivered= */ false,
        /* initiallyTerminal= */ true);
    this.result = result;
  }

  @Override
  public State state() {
    return result.isOk() ? State.SUCCEEDED : State.FAILED;
  }

  @Override
  Result<T> terminalResult() {
    return result;
  }

  @Override
  EarlyTerminationResult initiateEarlyTermination(State stopState, Throwable stopCause) {
    return EarlyTerminationResult.ALREADY_FINISHING_OR_TERMINAL;
  }
}
