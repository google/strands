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

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public final class ResultTest {

  @Test
  public void ok_stateAndAccessors() {
    Result<Integer> result = Result.ofValue(0);

    assertThat(result.isOk()).isTrue();
    assertThat(result.isFailed()).isFalse();
    assertThat(result.value()).isEqualTo(0);
    assertThat(result.get()).isEqualTo(0);
    assertThrows(IllegalStateException.class, result::failure);
  }

  @Test
  public void ok_preservesNullValue() {
    Result<String> result = Result.ofValue(null);

    assertThat(result.isOk()).isTrue();
    assertThat(result.value()).isNull();
    assertThat(result.get()).isNull();
    assertThat(result.getOrDefault("fallback")).isNull();
  }

  @Test
  public void failed_stateAndAccessors() {
    IllegalArgumentException exception = new IllegalArgumentException("bad");
    Result<Integer> result = Result.ofFailure(exception);

    assertThat(result.isOk()).isFalse();
    assertThat(result.isFailed()).isTrue();
    assertThat(result.failure()).isSameInstanceAs(exception);

    IllegalStateException valueEx = assertThrows(IllegalStateException.class, result::value);
    assertThat(valueEx).hasCauseThat().isSameInstanceAs(exception);

    FailedTaskException getEx = assertThrows(FailedTaskException.class, result::get);
    assertThat(getEx).hasCauseThat().isSameInstanceAs(exception);
  }

  @Test
  public void ofFailure_null_throwsNullPointerException() {
    assertThrows(NullPointerException.class, () -> Result.ofFailure(null));
  }

  @Test
  public void runCatching_capturesValueAndNonInterruptedFailures() throws Exception {
    assertThat(Result.runCatching(() -> "hello")).isEqualTo(Result.ofValue("hello"));
    assertThat(Result.runCatching(() -> null)).isEqualTo(Result.ofValue(null));

    IOException ioEx = new IOException("disk");
    Result<String> failed =
        Result.runCatching(
            () -> {
              throw ioEx;
            });
    assertThat(failed.isFailed()).isTrue();
    assertThat(failed.failure()).isSameInstanceAs(ioEx);
  }

  @Test
  public void runCatching_neverSwallowsInterruptedException() {
    InterruptedException ie = new InterruptedException("stop");
    InterruptedException thrown =
        assertThrows(
            InterruptedException.class,
            () ->
                Result.runCatching(
                    () -> {
                      throw ie;
                    }));
    assertThat(thrown).isSameInstanceAs(ie);
  }

  @Test
  public void ifOkAndIfFailed_chainableTaps() {
    AtomicInteger okVal = new AtomicInteger();
    AtomicReference<Throwable> failVal = new AtomicReference<>();

    Result<Integer> ok = Result.ofValue(7);
    assertThat(ok.ifOk(okVal::set).ifFailed(failVal::set)).isSameInstanceAs(ok);
    assertThat(okVal.get()).isEqualTo(7);
    assertThat(failVal.get()).isNull();

    IllegalStateException err = new IllegalStateException("err");
    Result<Integer> failed = Result.ofFailure(err);
    assertThat(failed.ifOk(_ -> okVal.set(99)).ifFailed(failVal::set)).isSameInstanceAs(failed);
    assertThat(okVal.get()).isEqualTo(7);
    assertThat(failVal.get()).isSameInstanceAs(err);
  }

  @Test
  public void mapAndFlatMap_transformOkAndPreserveFailed() throws Exception {
    Result<Integer> ok = Result.ofValue(3);
    assertThat(ok.map(v -> "n=" + v)).isEqualTo(Result.ofValue("n=3"));
    assertThat(ok.flatMap(v -> Result.ofValue(v * 2))).isEqualTo(Result.ofValue(6));

    IOException err = new IOException("fail");
    assertThat(ok.flatMap(_ -> Result.ofFailure(err)).failure()).isSameInstanceAs(err);

    Result<Integer> failed = Result.ofFailure(err);
    assertThat(failed.map(v -> "n=" + v).failure()).isSameInstanceAs(err);
    assertThat(failed.flatMap(v -> Result.ofValue(v * 2)).failure()).isSameInstanceAs(err);
  }

  @Test
  public void recover_allThreeFilterForms() throws Exception {
    IOException io = new IOException("io-msg");
    Result<String> failed = Result.ofFailure(io);

    assertThat(failed.recover(t -> "any:" + t.getMessage())).isEqualTo(Result.ofValue("any:io-msg"));
    assertThat(failed.recover(IOException.class, e -> "io:" + e.getMessage()))
        .isEqualTo(Result.ofValue("io:io-msg"));
    assertThat(failed.recover(IllegalArgumentException.class, _ -> "wrong"))
        .isSameInstanceAs(failed);
    assertThat(failed.recover(t -> Objects.equals(t.getMessage(), "io-msg"), _ -> "pred-ok"))
        .isEqualTo(Result.ofValue("pred-ok"));
    assertThat(failed.recover(_ -> false, _ -> "no")).isSameInstanceAs(failed);

    Result<String> ok = Result.ofValue("good");
    assertThat(ok.recover(_ -> "unused")).isSameInstanceAs(ok);
    assertThat(ok.recover(IOException.class, _ -> "unused")).isSameInstanceAs(ok);
    assertThat(ok.recover(_ -> true, _ -> "unused")).isSameInstanceAs(ok);
  }

  @Test
  public void flatRecover_allThreeFilterForms() throws Exception {
    IOException io = new IOException("io-msg");
    RuntimeException secondary = new RuntimeException("secondary");
    Result<String> failed = Result.ofFailure(io);

    assertThat(failed.flatRecover(_ -> Result.ofValue("recovered")))
        .isEqualTo(Result.ofValue("recovered"));
    assertThat(failed.flatRecover(IOException.class, _ -> Result.ofFailure(secondary)).failure())
        .isSameInstanceAs(secondary);
    assertThat(failed.flatRecover(IllegalArgumentException.class, _ -> Result.ofValue("no")))
        .isSameInstanceAs(failed);
    assertThat(failed.flatRecover(Predicate.isEqual(io), _ -> Result.ofValue("pred")))
        .isEqualTo(Result.ofValue("pred"));
    assertThat(failed.flatRecover(_ -> false, _ -> Result.ofValue("no"))).isSameInstanceAs(failed);

    Result<String> ok = Result.ofValue("ok");
    assertThat(ok.flatRecover(_ -> Result.ofValue("x"))).isSameInstanceAs(ok);
  }

  @Test
  public void throwIf_allThreeForms() throws Exception {
    IOException io = new IOException("io-msg");
    Result<String> failed = Result.ofFailure(io);

    // 1-arg typed rethrow
    IOException rethrown = assertThrows(IOException.class, () -> failed.throwIf(IOException.class));
    assertThat(rethrown).isSameInstanceAs(io);
    assertThat(failed.throwIf(IllegalArgumentException.class)).isSameInstanceAs(failed);

    // 2-arg typed translate
    IllegalStateException translated =
        assertThrows(
            IllegalStateException.class,
            () ->
                failed.throwIf(
                    IOException.class, e -> new IllegalStateException("wrapped:" + e.getMessage())));
    assertThat(translated).hasMessageThat().isEqualTo("wrapped:io-msg");
    assertThat(
            failed.throwIf(IllegalArgumentException.class, _ -> new IllegalStateException("no")))
        .isSameInstanceAs(failed);

    // Predicate translate
    Predicate<Throwable> matchesIo = Predicate.isEqual(io);
    IllegalStateException predThrown =
        assertThrows(
            IllegalStateException.class,
            () -> failed.throwIf(matchesIo, _ -> new IllegalStateException("pred")));
    assertThat(predThrown).hasMessageThat().isEqualTo("pred");
    assertThat(failed.throwIf(_ -> false, _ -> new IllegalStateException("no")))
        .isSameInstanceAs(failed);

    // Ok passes through all forms
    Result<String> ok = Result.ofValue("fine");
    assertThat(ok.throwIf(IOException.class)).isSameInstanceAs(ok);
    assertThat(ok.throwIf(IOException.class, _ -> new IllegalStateException())).isSameInstanceAs(ok);
    assertThat(ok.throwIf(_ -> true, _ -> new IllegalStateException())).isSameInstanceAs(ok);
  }

  @Test
  public void terminalUnwrappers_getOrDefault_getOrElse_getOrThrow_fold() throws Exception {
    Result<String> ok = Result.ofValue("val");
    IOException io = new IOException("boom");
    Result<String> failed = Result.ofFailure(io);

    assertThat(ok.getOrDefault("def")).isEqualTo("val");
    assertThat(failed.getOrDefault("def")).isEqualTo("def");

    assertThat(ok.getOrElse(_ -> "else")).isEqualTo("val");
    assertThat(failed.getOrElse(t -> "else:" + t.getMessage())).isEqualTo("else:boom");

    assertThat(ok.getOrThrow(IllegalStateException::new)).isEqualTo("val");
    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class, () -> failed.getOrThrow(IllegalStateException::new));
    assertThat(thrown).hasCauseThat().isSameInstanceAs(io);

    String okFolded = ok.fold(s -> "ok:" + s, t -> "fail:" + t.getMessage());
    String failedFolded = failed.fold(s -> "ok:" + s, t -> "fail:" + t.getMessage());
    assertThat(okFolded).isEqualTo("ok:val");
    assertThat(failedFolded).isEqualTo("fail:boom");
  }

  @Test
  public void pecsCompliance() throws Exception {
    Result<Integer> result = Result.ofValue(1);
    AtomicReference<Number> captured = new AtomicReference<>();
    Consumer<Number> action = captured::set;

    result.ifOk(action);
    assertThat(captured.get()).isEqualTo(1);

    Transform<Number, String, Exception> transform = n -> "number " + n;
    assertThat(result.map(transform).value()).isEqualTo("number 1");
  }

  @Test
  public void nullCallbackReturns_throwNullPointerException() {
    Result<String> ok = Result.ofValue("val");
    Result<String> failed = Result.ofFailure(new IOException("boom"));

    assertThrows(NullPointerException.class, () -> ok.flatMap(_ -> null));
    assertThrows(NullPointerException.class, () -> failed.flatRecover(_ -> null));
    assertThrows(
        NullPointerException.class, () -> failed.flatRecover(IOException.class, _ -> null));
    assertThrows(NullPointerException.class, () -> failed.flatRecover(_ -> true, _ -> null));
    assertThrows(NullPointerException.class, () -> failed.throwIf(IOException.class, _ -> null));
    assertThrows(NullPointerException.class, () -> failed.throwIf(_ -> true, _ -> null));
    assertThrows(NullPointerException.class, () -> failed.getOrThrow(_ -> null));
  }

  @Test
  public void callbacks_propagateThrownExceptionsDirectlyWithoutCapturing() {
    Result<String> ok = Result.ofValue("val");
    Result<String> failed = Result.ofFailure(new IOException("original"));
    IOException checkedBoom = new IOException("callback-checked");
    IllegalStateException uncheckedBoom = new IllegalStateException("callback-unchecked");

    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    ok.ifOk(
                        _ -> {
                          throw uncheckedBoom;
                        })))
        .isSameInstanceAs(uncheckedBoom);
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    failed.ifFailed(
                        _ -> {
                          throw uncheckedBoom;
                        })))
        .isSameInstanceAs(uncheckedBoom);

    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    ok.map(
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    ok.map(
                        _ -> {
                          throw uncheckedBoom;
                        })))
        .isSameInstanceAs(uncheckedBoom);
    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    ok.flatMap(
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    ok.flatMap(
                        _ -> {
                          throw uncheckedBoom;
                        })))
        .isSameInstanceAs(uncheckedBoom);

    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    failed.recover(
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    failed.recover(
                        IOException.class,
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    failed.recover(
                        _ -> true,
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    failed.recover(
                        _ -> {
                          throw uncheckedBoom;
                        },
                        _ -> "unused")))
        .isSameInstanceAs(uncheckedBoom);

    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    failed.flatRecover(
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    failed.flatRecover(
                        IOException.class,
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    failed.flatRecover(
                        _ -> true,
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    failed.flatRecover(
                        _ -> {
                          throw uncheckedBoom;
                        },
                        _ -> ok)))
        .isSameInstanceAs(uncheckedBoom);

    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    failed.throwIf(
                        IOException.class,
                        _ -> {
                          throw uncheckedBoom;
                        })))
        .isSameInstanceAs(uncheckedBoom);
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    failed.throwIf(
                        _ -> {
                          throw uncheckedBoom;
                        },
                        _ -> new RuntimeException("unused"))))
        .isSameInstanceAs(uncheckedBoom);
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    failed.throwIf(
                        _ -> true,
                        _ -> {
                          throw uncheckedBoom;
                        })))
        .isSameInstanceAs(uncheckedBoom);

    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    failed.getOrElse(
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IllegalStateException.class,
                () ->
                    failed.getOrThrow(
                        _ -> {
                          throw uncheckedBoom;
                        })))
        .isSameInstanceAs(uncheckedBoom);

    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    ok.fold(
                        _ -> {
                          throw checkedBoom;
                        },
                        _ -> "unused")))
        .isSameInstanceAs(checkedBoom);
    assertThat(
            assertThrows(
                IOException.class,
                () ->
                    failed.fold(
                        _ -> "unused",
                        _ -> {
                          throw checkedBoom;
                        })))
        .isSameInstanceAs(checkedBoom);
  }

  @Test
  public void nullArguments_throwNullPointerExceptionEagerlyEvenOnInactiveBranch() {
    Result<String> ok = Result.ofValue("val");
    Result<String> failed = Result.ofFailure(new IOException("boom"));

    assertThrows(NullPointerException.class, () -> Result.runCatching(null));

    assertThrows(NullPointerException.class, () -> failed.ifOk(null));
    assertThrows(NullPointerException.class, () -> ok.ifFailed(null));
    assertThrows(NullPointerException.class, () -> failed.map(null));
    assertThrows(NullPointerException.class, () -> failed.flatMap(null));

    assertThrows(NullPointerException.class, () -> ok.recover(null));
    assertThrows(
        NullPointerException.class, () -> ok.recover((Class<IOException>) null, _ -> "unused"));
    assertThrows(NullPointerException.class, () -> ok.recover(IOException.class, null));
    assertThrows(
        NullPointerException.class, () -> ok.recover((Predicate<Throwable>) null, _ -> "unused"));
    assertThrows(NullPointerException.class, () -> ok.recover(_ -> true, null));

    assertThrows(NullPointerException.class, () -> ok.flatRecover(null));
    assertThrows(
        NullPointerException.class, () -> ok.flatRecover((Class<IOException>) null, _ -> ok));
    assertThrows(NullPointerException.class, () -> ok.flatRecover(IOException.class, null));
    assertThrows(
        NullPointerException.class, () -> ok.flatRecover((Predicate<Throwable>) null, _ -> ok));
    assertThrows(NullPointerException.class, () -> ok.flatRecover(_ -> true, null));

    assertThrows(NullPointerException.class, () -> ok.throwIf(null));
    assertThrows(
        NullPointerException.class,
        () -> ok.throwIf((Class<IOException>) null, _ -> new IllegalStateException()));
    assertThrows(NullPointerException.class, () -> ok.throwIf(IOException.class, null));
    assertThrows(
        NullPointerException.class,
        () -> ok.throwIf((Predicate<Throwable>) null, _ -> new IllegalStateException()));
    assertThrows(NullPointerException.class, () -> ok.throwIf(_ -> true, null));

    assertThrows(NullPointerException.class, () -> ok.getOrElse(null));
    assertThrows(NullPointerException.class, () -> ok.getOrThrow(null));

    assertThrows(NullPointerException.class, () -> ok.fold(null, _ -> "unused"));
    assertThrows(NullPointerException.class, () -> ok.fold(s -> s, null));
    assertThrows(NullPointerException.class, () -> failed.fold(null, _ -> "unused"));
    assertThrows(NullPointerException.class, () -> failed.fold(s -> s, null));
  }

  @Test
  public void nullableOutputs_failedTaskExceptionIdempotency_andEdgeCases() throws Exception {
    Result<String> ok = Result.ofValue("val");
    Result<String> failed = Result.ofFailure(new IOException("boom"));

    Result<String> mappedNull = ok.map(_ -> null);
    assertThat(mappedNull.isOk()).isTrue();
    assertThat(mappedNull.value()).isNull();

    Result<String> recoveredNull = failed.recover(_ -> null);
    assertThat(recoveredNull.isOk()).isTrue();
    assertThat(recoveredNull.value()).isNull();

    assertThat(failed.getOrDefault(null)).isNull();
    assertThat(failed.getOrElse(_ -> null)).isNull();
    String okFoldedNull = ok.fold(_ -> null, _ -> "unused");
    String failedFoldedNull = failed.fold(_ -> "unused", _ -> null);
    assertThat(okFoldedNull).isNull();
    assertThat(failedFoldedNull).isNull();

    FailedTaskException existingFte = new FailedTaskException(new IOException("wrapped-once"));
    Result<String> existingFteResult = Result.ofFailure(existingFte);
    FailedTaskException rethrown =
        assertThrows(FailedTaskException.class, existingFteResult::get);
    assertThat(rethrown).isSameInstanceAs(existingFte);

    assertThat(ok.flatRecover(IOException.class, _ -> Result.ofValue("unused")))
        .isSameInstanceAs(ok);
    assertThat(ok.flatRecover(_ -> true, _ -> Result.ofValue("unused"))).isSameInstanceAs(ok);

    AssertionError error = new AssertionError("non-interrupted-error");
    Result<String> capturedError =
        Result.runCatching(
            () -> {
              throw error;
            });
    assertThat(capturedError.isFailed()).isTrue();
    assertThat(capturedError.failure()).isSameInstanceAs(error);
  }

  @Test
  public void failed_asWrappedException_wrapsIdempotentlyAndWorksInSwitch() {
    IOException checked = new IOException("io");
    Result.Failed<String> checkedFailed = new Result.Failed<>(checked);
    assertThat(checkedFailed.asWrappedException()).hasCauseThat().isSameInstanceAs(checked);

    IllegalArgumentException unchecked = new IllegalArgumentException("bad");
    Result.Failed<String> uncheckedFailed = new Result.Failed<>(unchecked);
    assertThat(uncheckedFailed.asWrappedException()).hasCauseThat().isSameInstanceAs(unchecked);

    FailedTaskException existing = new FailedTaskException(checked);
    Result.Failed<String> alreadyWrapped = new Result.Failed<>(existing);
    assertThat(alreadyWrapped.asWrappedException()).isSameInstanceAs(existing);

    Result<String> result = Result.ofFailure(checked);
    FailedTaskException thrown =
        assertThrows(FailedTaskException.class, () -> unwrapViaSwitch(result));
    assertThat(thrown).hasCauseThat().isSameInstanceAs(checked);
    assertThat(unwrapViaSwitch(Result.ofValue("ok"))).isTrue();
  }

  private static boolean unwrapViaSwitch(Result<String> result) {
    return switch (result) {
      case Result.Ok(_) -> true;
      case Result.Failed<?> f -> throw f.asWrappedException();
    };
  }
}
