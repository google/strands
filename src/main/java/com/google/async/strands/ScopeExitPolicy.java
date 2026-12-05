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

/**
 * Monotonic scope-exit policy governing automatic normal-exit actions and post-barrier outcome
 * disposition for undelivered {@link Strand}s.
 *
 * <p>Valid monotonic transitions: {@code UNASSIGNED -> AWAIT_AND_REPORT -> CANCEL_AND_DISCARD}, or
 * {@code UNASSIGNED -> CANCEL_AND_DISCARD}.
 */
enum ScopeExitPolicy {
  UNASSIGNED,
  AWAIT_AND_REPORT,
  CANCEL_AND_DISCARD
}
