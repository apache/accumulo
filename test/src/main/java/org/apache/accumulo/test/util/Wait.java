/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.accumulo.test.util;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

import java.util.concurrent.Callable;
import java.util.function.ToIntFunction;

import org.apache.accumulo.core.util.CountDownTimer;

import com.google.common.base.Preconditions;

public class Wait {

  public static final long MAX_WAIT_MILLIS = SECONDS.toMillis(30);
  public static final long SLEEP_MILLIS = 250;

  /**
   * Get the user-specified timeout.factor value from the system properties. The parsed value must
   * be a valid integer greater-than-or-equal-to 1. On a parse error, including parsing values less
   * than 1, the caller can handle the error and substitute in a different value, which could be any
   * integer (even less than 1).
   *
   * @param onError allows parse exceptions to be detected and the value replaced with a substitute
   * @return the parsed value or the value from the onError function, if an error occurred
   */
  public static int getTimeoutFactor(ToIntFunction<NumberFormatException> onError) {
    String timeoutString = System.getProperty("timeout.factor", "1");
    try {
      int factor = Integer.parseInt(timeoutString);
      if (factor < 1) {
        throw new NumberFormatException("timeout.factor must be at least 1");
      }
      return factor;
    } catch (NumberFormatException e) {
      return onError.applyAsInt(e);
    }

  }

  public interface Condition {
    boolean isSatisfied() throws Exception;
  }

  /**
   * Wait for the provided condition - will throw an IllegalStateException if the wait exceeds the
   * default wait period of {@link #MAX_WAIT_MILLIS} with a retry period of {@link #SLEEP_MILLIS}.
   * Both are scaled by the timeout factor.
   *
   * @param condition when condition evaluates true, return from wait
   */
  public static void waitFor(Condition condition) {
    waitFor(condition, MAX_WAIT_MILLIS);
  }

  /**
   * Wait for the provided callable to return non-null - will throw an IllegalStateException if the
   * wait exceeds the default wait period of {@link #MAX_WAIT_MILLIS} with a retry period of
   * {@link #SLEEP_MILLIS}. Both are scaled by the timeout factor.
   *
   * @param callable when condition evaluates to non-null, return from wait
   * @return the first non-null value returned from the callable
   */
  public static <T> T waitUntil(final Callable<T> callable) {
    return waitUntil(callable, MAX_WAIT_MILLIS);
  }

  /**
   * Wait for the provided condition - will throw an IllegalStateException if the wait exceeds the
   * default wait period of {@link #MAX_WAIT_MILLIS} with a retry period of {@link #SLEEP_MILLIS}.
   * Both are scaled by the timeout factor.
   *
   * @param condition when condition evaluates true, return from wait
   * @param failMessage optional message to include in IllegalStateException if condition not met
   *        before expiration.
   */
  public static void waitFor(final Condition condition, final String failMessage) {
    waitFor(condition, MAX_WAIT_MILLIS, SLEEP_MILLIS, failMessage);
  }

  /**
   * Wait for the provided callable to return non-null - will throw an IllegalStateException if the
   * wait exceeds the default wait period of {@link #MAX_WAIT_MILLIS} with a retry period of
   * {@link #SLEEP_MILLIS}. Both are scaled by the timeout factor.
   *
   * @param callable when condition evaluates to non-null, return from wait
   * @param failMessage optional message to include in IllegalStateException if condition not met
   *        before expiration.
   * @return the first non-null value returned from the callable
   */
  public static <T> T waitUntil(final Callable<T> callable, final String failMessage) {
    return waitUntil(callable, MAX_WAIT_MILLIS, SLEEP_MILLIS, failMessage);
  }

  /**
   * Wait for the provided condition - will throw an IllegalStateException if the wait exceeds the
   * given wait duration with a default retry period of {@link #SLEEP_MILLIS}. Both are scaled by
   * the timeout factor.
   *
   * @param condition when condition evaluates true, return from wait
   * @param duration maximum total time to wait (milliseconds)
   */
  public static void waitFor(final Condition condition, final long duration) {
    waitFor(condition, duration, SLEEP_MILLIS);
  }

  /**
   * Wait for the provided callable to return non-null - will throw an IllegalStateException if the
   * wait exceeds the given wait duration with a default retry period of {@link #SLEEP_MILLIS}. Both
   * are scaled by the timeout factor.
   *
   * @param callable when condition evaluates to non-null, return from wait
   * @param duration maximum total time to wait (milliseconds)
   * @return the first non-null value returned from the callable
   */
  public static <T> T waitUntil(final Callable<T> callable, final long duration) {
    return waitUntil(callable, duration, SLEEP_MILLIS);
  }

  /**
   * Wait for the provided condition - will throw an IllegalStateException if the wait exceeds the
   * given wait duration.
   *
   * @param condition when condition evaluates true, return from wait
   * @param duration maximum total time to wait (milliseconds)
   * @param sleepMillis time to sleep between condition checks
   */
  public static void waitFor(final Condition condition, final long duration,
      final long sleepMillis) {
    waitFor(condition, duration, sleepMillis, "");
  }

  /**
   * Wait for the provided callable to return non-null - will throw an IllegalStateException if the
   * wait exceeds the given wait duration.
   *
   * @param callable when condition evaluates to non-null, return from wait
   * @param duration maximum total time to wait (milliseconds)
   * @param sleepMillis time to sleep between condition checks
   * @return the first non-null value returned from the callable
   */
  public static <T> T waitUntil(final Callable<T> callable, final long duration,
      final long sleepMillis) {
    return waitUntil(callable, duration, sleepMillis, "");
  }

  /**
   * Wait for the provided condition - will throw an IllegalStateException if the wait exceeds the
   * given wait duration.
   *
   * @param condition when condition evaluates true, return from wait
   * @param duration maximum total time to wait (milliseconds)
   * @param sleepMillis time to sleep between condition checks
   * @param failMessage optional message to include in IllegalStateException if condition not met
   *        before expiration.
   */
  public static void waitFor(final Condition condition, final long duration, final long sleepMillis,
      final String failMessage) {
    Callable<String> callable = () -> condition.isSatisfied() ? "" : null;
    Preconditions.checkState(waitUntil(callable, duration, sleepMillis, failMessage).isEmpty());
  }

  /**
   * Wait for the provided callable to return non-null - will throw an IllegalStateException if the
   * wait exceeds the given wait duration.
   *
   * @param callable when condition evaluates to non null, return from wait
   * @param duration maximum total time to wait (milliseconds)
   * @param sleepMillis time to sleep between condition checks
   * @param failMessage optional message to include in IllegalStateException if condition not met
   *        before expiration.
   * @return the first non-null value returned from the callable
   */
  public static <T> T waitUntil(final Callable<T> callable, final long duration,
      final long sleepMillis, final String failMessage) {

    final int timeoutFactor = getTimeoutFactor(e -> 1); // default to factor of 1

    final long scaledWaitMillis = multiplyClampToRange(duration, timeoutFactor);
    final long scaledSleepMillis = multiplyClampToRange(sleepMillis, timeoutFactor);

    final CountDownTimer maxWaitTimer = CountDownTimer.startNew(scaledWaitMillis, MILLISECONDS);
    T value = null;
    try {
      value = callable.call();
      while (value == null && !maxWaitTimer.isExpired()) {
        MILLISECONDS.sleep(scaledSleepMillis);
        value = callable.call();
      }
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(failMessage + " Interrupted during wait", ex);
    } catch (Exception ex) {
      throw new IllegalStateException(failMessage + ". Failed because of exception in condition",
          ex);
    }

    Preconditions.checkArgument(!(value instanceof Boolean),
        "Use waitFor() instead of waitUntil() for booleans.");

    if (value == null) {
      throw new IllegalStateException(failMessage + ". Timeout exceeded");
    }

    return value;
  }

  /**
   * @return the product of the inputs, clamped to the range [0, Long.MAX_VALUE]
   */
  private static long multiplyClampToRange(long value, int factor) {
    if (value <= 0 || factor <= 0) {
      return 0;
    }
    try {
      return Math.multiplyExact(value, factor);
    } catch (ArithmeticException e) {
      return Long.MAX_VALUE;
    }
  }
}
