/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.airflow.e2e.nativedag;

import static java.lang.System.Logger.Level.INFO;
import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;
import static org.apache.airflow.e2e.NativeBundleBuilder.QUEUE;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.airflow.sdk.*;
import org.apache.airflow.sdk.deadline.Deadlines;
import org.apache.airflow.sdk.python.Python;

/**
 * Callbacks and deadline alerts on Dags declared in Java.
 *
 * <p>{@code java_callbacks} has Dag callbacks (a function and a Python callback), task callbacks of
 * every type, and three deadline alerts with Python callbacks. Trigger it with {@code {"fail":
 * true}} to make {@code boom} fail. The other Dags each show one case: a deadline that passes
 * ({@code java_callbacks_deadline}), a Dag callback that throws ({@code java_callbacks_throw}), a
 * task that Airflow fails after its runtime is gone ({@code java_callbacks_interrupt}), a failure
 * callback that holds its task in {@code running} and a skipped task ({@code
 * java_callbacks_window}), and a success callback that outlasts {@code [core]
 * task_success_overtime} ({@code java_callbacks_overtime}).
 *
 * <p>Every function writes a line to {@code java-callbacks.jsonl} in {@code $CALLBACK_MARK_DIR},
 * because a Dag callback runs in the Dag processor and the REST API serves no log for it. The
 * plugins {@code callbacks_plugin} and {@code callbacks_listener} write {@code py-callbacks.jsonl}
 * and {@code listener.jsonl} there.
 */
public class CallbacksDags {
  private static final System.Logger log = System.getLogger(CallbacksDags.class.getName());
  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** The file the functions write to, in {@code $CALLBACK_MARK_DIR} (default {@code /tmp}). */
  public static final String MARK_FILE = "java-callbacks.jsonl";

  static void mark(String name, CallbackContext context) {
    log.log(INFO, "callback: {0}", name);
    var line = new LinkedHashMap<String, Object>();
    line.put("name", name);
    line.put("source", context.source.name().toLowerCase(Locale.ROOT));
    line.put("task", context.ti == null ? null : context.ti.taskId);
    line.put("try", context.ti == null ? null : context.ti.tryNumber);
    var run =
        context.dagRun != null
            ? context.dagRun
            : context.ti == null ? null : context.ti.getDagRun();
    line.put("run", run == null ? null : run.runId);
    line.put("error", context.error);
    line.put("reason", context.reason);
    line.put("deadline", context.deadline == null ? null : context.deadline.id);
    try {
      var directory = Path.of(System.getenv().getOrDefault("CALLBACK_MARK_DIR", "/tmp"));
      Files.createDirectories(directory);
      Files.writeString(
          directory.resolve(MARK_FILE), MAPPER.writeValueAsString(line) + "\n", CREATE, APPEND);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static Callback marking(String name) {
    return (context, client) -> mark(name, context);
  }

  private static void sleep(long millis) {
    try {
      Thread.sleep(millis);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static PythonCallback notify(String channel) {
    return Python.callbackRef("callbacks_plugin.notify", Map.of("channel", channel));
  }

  public static class Ok implements Task {
    @Override
    public void execute(Context context, Client client) {
      client.setXCom("fine");
    }
  }

  public static class Flaky implements Task {
    @Override
    public void execute(Context context, Client client) {
      if (context.ti.tryNumber == 1) {
        throw new IllegalStateException("flaky first try");
      }
      client.setXCom("second try");
    }
  }

  /** Fails when the run's conf says {@code fail}. */
  public static class Boom implements Task {
    @Override
    public void execute(Context context, Client client) {
      if (Boolean.TRUE.equals(context.dagRun.conf.get("fail"))) {
        throw new IllegalStateException("boom failed");
      }
      client.setXCom("boom survived");
    }
  }

  /** Outlives a 5 second deadline alert. */
  public static class Slow implements Task {
    @Override
    public void execute(Context context, Client client) {
      sleep(30_000);
      client.setXCom("done");
    }
  }

  public static class AlwaysFails implements Task {
    @Override
    public void execute(Context context, Client client) {
      throw new IllegalStateException("fails on purpose");
    }
  }

  /** Kills its supervisor, so no state is reported and Airflow fails the task. */
  public static class KillsSupervisor implements Task {
    @Override
    public void execute(Context context, Client client) {
      ProcessHandle.current().parent().ifPresent(ProcessHandle::destroyForcibly);
      sleep(300_000);
    }
  }

  public static class SkipsItself implements Task {
    @Override
    public void execute(Context context, Client client) {
      throw new AirflowSkipException("nothing to do");
    }
  }

  private static DagDef dag(String id) {
    return new DagDef(id)
        .config("catchup", false)
        .config("tags", List.of("java-sdk", "native", "e2e", "callbacks"))
        .config("queue", QUEUE);
  }

  /** The five task callbacks, each marking its own name, and a Python callback for a failure. */
  private static TaskRef<?> withCallbacks(TaskRef<?> task, String name) {
    return task.onExecuteCallback(marking("onExecute:" + name))
        .onSuccessCallback(marking("onSuccess:" + name))
        .onFailureCallback(marking("onFailure:" + name))
        .onFailureCallback(notify("#" + name))
        .onRetryCallback(marking("onRetry:" + name))
        .onSkippedCallback(marking("onSkipped:" + name));
  }

  public static List<DagDef> build() {
    var main =
        dag("java_callbacks")
            .onSuccessCallback(marking("notifyTeam"))
            .onSuccessCallback(notify("#ops"))
            .onFailureCallback(marking("page"))
            .deadline(
                new DeadlineAlert(
                    "sla", Deadlines.dagRunQueuedAt(), Duration.ofHours(1), notify("#sla")),
                new DeadlineAlert(
                    "py", Deadlines.dagRunLogicalDate(), Duration.ofHours(2), notify("#late")),
                new DeadlineAlert(
                    "rt",
                    Python.deadlineReferenceRef("callbacks_plugin.EveryRun", Map.of()),
                    Duration.ofMinutes(10),
                    notify("#rt")));
    var ok = withCallbacks(main.task("ok", Ok.class), "ok");
    var flaky =
        withCallbacks(
            main.task("flaky", Flaky.class)
                .config("retries", 1)
                .config("retry_delay", Duration.ofSeconds(2)),
            "flaky");
    var boom = withCallbacks(main.task("boom", Boom.class).config("retries", 0), "boom");
    ok.before(flaky);
    ok.before(boom);

    // The task outlives a 5 second alert. The alert's callback runs while the run goes on and does
    // not change its result.
    var deadline =
        dag("java_callbacks_deadline")
            .deadline(
                new DeadlineAlert(
                    "sla", Deadlines.dagRunQueuedAt(), Duration.ofSeconds(5), notify("#deadline")));
    deadline.task("slow", Slow.class);

    // A failing Dag whose second failure callback throws. The callbacks around it still run.
    var thrower =
        dag("java_callbacks_throw")
            .onFailureCallback(
                marking("page"),
                (context, client) -> {
                  throw new IllegalStateException("explode failed on purpose");
                },
                marking("notifyTeam"));
    thrower.task("boom", AlwaysFails.class);

    // The task kills its supervisor, so Airflow fails it with no state reported. The failure
    // callback of such a task runs in the Dag processor.
    var interrupt = dag("java_callbacks_interrupt");
    interrupt
        .task("slow", KillsSupervisor.class)
        .config("retries", 0)
        .onFailureCallback(marking("pageTask"))
        .onRetryCallback(marking("pageTask"));

    // The state callback of a task runs after its state is sent. fail_slow holds the failed task
    // instance in running while its failure callback sleeps, and skip_me skips itself.
    var window = dag("java_callbacks_window");
    window
        .task("fail_slow", AlwaysFails.class)
        .config("retries", 0)
        .onFailureCallback(
            (context, client) -> {
              mark("onFailure:fail_slow:start", context);
              sleep(8_000);
              mark("onFailure:fail_slow:end", context);
            });
    withCallbacks(window.task("skip_me", SkipsItself.class), "skip_me");

    // A success callback that runs longer than [core] task_success_overtime (20 seconds by default)
    // is stopped with the runtime, and the task stays success.
    var overtime = dag("java_callbacks_overtime");
    overtime
        .task("late_success", Ok.class)
        .onSuccessCallback(
            (context, client) -> {
              mark("onSuccess:late_success:start", context);
              sleep(60_000);
              mark("onSuccess:late_success:end", context);
            })
        .onSuccessCallback(notify("#late_success"));

    return List.of(main, deadline, thrower, interrupt, window, overtime);
  }
}
