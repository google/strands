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

import org.jspecify.annotations.Nullable;

/**
 * Exception escalated once per normal scope exit to {@link Environment#unhandledExceptionHandler()}
 * with {@link Environment.UnhandledSource#UNDELIVERED_STRAND_OUTCOME} when one or more owned {@link
 * Strand}s with default ({@code Unassigned}) scope-exit policy exit the scope with undelivered
 * outcomes.
 *
 * <p>Any reportable failures from those undelivered strands are attached as suppressed exceptions.
 */
public final class UndeliveredStrandOutcomeException extends RuntimeException {

  /** Creates an {@link UndeliveredStrandOutcomeException} with the given optional message. */
  public UndeliveredStrandOutcomeException(@Nullable String message) {
    super(message);
  }
}
