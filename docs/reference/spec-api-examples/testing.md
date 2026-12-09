# Strands Testing Harness — Illustrative Java API Examples

> [!IMPORTANT]
> **Non-Normative — Illustrative Only:** These Java API examples illustrate the
> behavior defined in [`spec/testing.md`](../spec/testing.md) using the JUnit 4
> Java API design ([`api-design.md`](../api-design.md)). They are **not**
> authoritative; if any example conflicts with
> [`spec/testing.md`](../spec/testing.md), the specification always wins.

---

## 1. Declarative `@InStrand`, Method Opt-Out & Two-Road Rule Config (`[TEST-RULE-1..2]`)

### `[TEST-RULE-1]` Class-Level `@InStrand` With Method-Level `@InStrand(false)` Opt-Out

```java
@StrandsRule.InStrand
public final class OrderServiceTest {

  // Road 1 - Default rule:
  @Rule public final StrandsRule strands = StrandsRule.create();

  @Test
  public void fetchesOrderInScope() throws Exception {
    // Runs inside a fresh Execution Tree's Main Top-Level Scope:
    assertThat(Strands.inScope()).isTrue();
    Strand<String> s = Strands.async(() -> "order-42");
    assertThat(s.await()).isEqualTo("order-42");
  }

  @Test
  @StrandsRule.InStrand(false)
  public void rejectsOutOfScopeCall() {
    // Method-level @InStrand(false) overrides the class-level @InStrand:
    assertThat(Strands.inScope()).isFalse();
    assertThrows(IllegalStateException.class, () -> Strands.async(() -> "x"));
  }
}
```

### `[TEST-RULE-2]` Project-Reusable `StrandsRule.configureRule()` Recipe

```java
public final class SharedTestConfigs {
  // Immutable, @CheckReturnValue, safe as a static final constant across test suites
  // (using an explicit Environment avoids triggering [ENV-DEFAULT-2] during <clinit>;
  // if overlaying Environment.defaultEnvironment(), pass a lazy Supplier via
  // .environment(() -> ...) or build inside a lazy factory method):
  public static final StrandsRuleConfig SLOW_INTEGRATION_STRANDS =
      StrandsRule.configureRule()
          .environment(CUSTOM_TEST_ENV)
          .runTimeout(Duration.ofSeconds(30))
          .teardownGracePeriod(Duration.ofSeconds(2));
}

public final class CheckoutIntegrationTest {
  // Each test instance gets its own fresh, isolated StrandsRule:
  @Rule public final StrandsRule strands = SharedTestConfigs.SLOW_INTEGRATION_STRANDS.create();
}
```

---

## 2. Out-of-Strands-Scope Imperative Runs (`StrandsRule`) & Inline `StrandsAsserts` (`[TEST-RULE-2..3]`)

### `[TEST-RULE-3]` `run`, `runVoid`, `assertRunFails` & `StrandsAsserts.assertStrandFails`

```java
import static com.google.async.strands.testing.StrandsAsserts.assertStrandFails;
import static org.junit.Assert.assertThrows;

public final class FailureAssertionExamplesTest {
  @Rule public final StrandsRule strands = StrandsRule.create();

  @Test
  @StrandsRule.InStrand
  public void inScopeUnwrappedVsExactAssertions() {
    // 1. Semantic Strands failure assertion inside @InStrand (unwraps a single outer
    //    FailedTaskException if present, insulating tests from sync <-> Strands.async refactors):
    IOException io = assertStrandFails(IOException.class, () -> service.loadMissingItem());
    assertThat(io).hasMessageThat().contains("missing");

    // 2. Use standard JUnit assertThrows when asserting exact wrapper presence or absence
    //    (or pass FailedTaskException.class explicitly to assertStrandFails):
    Strand<String> failed = Strands.async(() -> { throw new IOException("boom"); });
    FailedTaskException wrapped = assertThrows(FailedTaskException.class, failed::await);
    assertThat(wrapped).hasCauseThat().isInstanceOf(IOException.class);
    // Note: StrandsRule Test Harness Failures ([TEST-RULE-2] #3, [TEST-RULE-4]) are
    // never matched by either assertStrandFails or assertRunFails ([TEST-RULE-3] #2-#3).
  }

  @Test
  public void unscopedImperativeRuns() {
    // 3. Value-returning & void direct runs (rethrow exact causes verbatim without
    //    wrappers; no throws clause required), with optional per-call Environment override:
    String value = strands.run(() -> Strands.async(() -> "hello").await());
    assertThat(value).isEqualTo("hello");

    String withCustomEnv = strands.run(CUSTOM_TEST_ENV, () -> Strands.async(() -> "custom").await());
    assertThat(withCustomEnv).isEqualTo("custom");

    AtomicBoolean ran = new AtomicBoolean(false);
    strands.runVoid(() -> Strands.launch(() -> ran.set(true)));
    assertThat(ran.get()).isTrue();

    // 4. Out-of-Strands-Scope single-lambda failure assertion (accepts void and value-returning
    //    expressions via ThrowingRunnable, excludes harness failures, and checks expectations):
    IOException io = strands.assertRunFails(IOException.class, () -> {
      throw new IOException("disk full");
    });
    assertThat(io).hasMessageThat().isEqualTo("disk full");

    IllegalArgumentException iae = strands.assertRunFails(
        IllegalArgumentException.class,
        () -> Strands.async(() -> "x").observeResultFor(Duration.ofMillis(-1)));
    assertThat(iae).isNotNull();

    // 5. Nested imperative calls inside an active Scope are synchronously rejected
    //    (in-Scope callers use Strands.scope/concurrent directly, or
    //    StrandsAsserts.assertStrandFails for failure assertions):
    strands.runVoid(() ->
        assertThrows(IllegalStateException.class, () -> strands.run(() -> "nested")));
  }
}
```

---

## 3. Unhandled Exception Escalation Capture & Expectations (`[TEST-RULE-4]`)

### `[TEST-RULE-4]` Expecting vs. Allowing `[ENV-ERR-1]` Escalations (Non-Consuming Matching & Precedence)

By default, any `[ENV-ERR-1]` escalation captured during a test **preempts**
test completion and fails the test with an `AssertionError`. Tests explicitly
verifying error-escalation paths declare expectations or allowances per test
(fresh per-launch escalation collector; top-level unscoped imperative calls
claim and reset pending rules per call):

```java
public final class UnhandledEscalationTest {
  @Rule public final StrandsRule strands = StrandsRule.create();

  @Test
  @StrandsRule.InStrand
  public void expectsUndeliveredStrandOutcomeEscalation() {
    // Expect at least one UNDELIVERED_STRAND_OUTCOME escalation:
    strands.expectUnhandledException(
        Environment.UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
        UndeliveredStrandOutcomeException.class);

    var _ =
        Strands.scope(
            () -> {
              var _ = Strands.async(() -> "intentionally-unawaited");
              return "normal-scope-return";
            });
    // Test passes: escalation matched the declaration.
  }

  @Test
  @StrandsRule.InStrand
  public void expectsCancellationCleanupFailure() throws Exception {
    strands.expectUnhandledException(
        Environment.UnhandledSource.UNDELIVERED_CANCELLATION_CLEANUP_FAILURE,
        e -> e instanceof IllegalStateException && "cleanup-bug".equals(e.getMessage()));

    var _ =
        Strands.scope(
            () -> {
              CountDownLatch started = new CountDownLatch(1);
              Strands.async(
                      () -> {
                        try {
                          started.countDown();
                          new CountDownLatch(1).await(); // Wait until Scope exit cancels this Strand.
                          return "unreachable";
                        } finally {
                          cleanupAndThrowBug(); // Throws IllegalStateException("cleanup-bug")
                        }
                      })
                  .onScopeExitCancelAndDiscard();
              // Synchronize on an explicit [CORE-EXEC-3] boundary so child is inside try-block:
              started.await();
              return "done";
            });
  }

  @Test
  @StrandsRule.InStrand
  public void allowsOptionalEscalationWithoutRequiringIt() {
    // Permitted zero or more times - does not fail if no escalation occurs
    // (1-arg overload matches any Throwable cause for that source):
    strands.allowUnhandledExceptions(
        Environment.UnhandledSource.COMPANION_ATTACHMENT_CLOSE_FAILURE);
    runOptionalCompanionCleanup();
  }

  @Test
  public void imperativeCallsScopeRulesPerCallAndEnforceFailurePrecedence() {
    // 1. Pending rules are atomically claimed and evaluated on the next top-level run:
    strands.expectUnhandledException(Environment.UnhandledSource.UNDELIVERED_STRAND_OUTCOME);
    strands.runVoid(() -> {
      var _ = Strands.async(() -> "leaked"); // Claims & verifies the rule above.
    });

    // 2. assertRunFails enforces unmet expectations after matching the expected failure
    //    type (see [TEST-RULE-4] for full five-level failure precedence):
    strands.expectUnhandledException(
        Environment.UnhandledSource.UNDELIVERED_STRAND_OUTCOME,
        UndeliveredStrandOutcomeException.class);
    IOException primary = strands.assertRunFails(IOException.class, () -> {
      // Inner Scope exits normally, emitting the expected UNDELIVERED_STRAND_OUTCOME:
      var _ =
          Strands.scope(
              () -> {
                var _ = Strands.async(() -> "leaked-inner");
                return null;
              });
      throw new IOException("expected-primary");
    });
    assertThat(primary).hasMessageThat().isEqualTo("expected-primary");
  }
}
```

---

## Behaviors Intentionally Not Illustrated With Code

The following normative rules in [`spec/testing.md`](../spec/testing.md) are
wall-clock timeout, test-runner-interruption, or post-return race invariants and
are intentionally verified via conformance tests rather than inline user-facing
code snippets:

* **`[TEST-RULE-2]` #3 Safety timeout & runner-interruption precedence:**
  Cancelling the Main Top-Level Scope's `StrandsFuture`, enforcing the bounded
  teardown grace period, restoring runner thread interruption status, and
  ensuring harness safety-timeout / runner-interruption `AssertionError`s take
  precedence over expected-failure matching.
* **`[TEST-RULE-4]` Post-return late escalation forwarding:** Atomically handing
  off the per-launch escalation collector after test completion so any late
  post-return escalation forwards cleanly to the underlying base `Environment`'s
  `UnhandledExceptionHandler` instead of racing with completed test assertions.
