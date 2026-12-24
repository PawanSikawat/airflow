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

package org.apache.airflow.sdk

import org.apache.airflow.sdk.execution.serializeDag
import org.apache.airflow.sdk.internal.TimetableImpl
import org.apache.airflow.sdk.schedule.Schedules
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.DisplayName
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.OffsetDateTime
import java.time.ZoneOffset

private fun message(block: () -> Unit): String? = assertThrows(IllegalArgumentException::class.java, block).message

private fun wire(timetable: Timetable): Any? = (timetable as TimetableImpl).wire

private fun form(
  path: String,
  vararg kwargs: Pair<String, Any?>,
) = mapOf("__type" to path, "__kwargs" to mapOf(*kwargs))

private const val TRIGGER = "airflow.timetables.trigger."
private const val INTERVAL = "airflow.timetables.interval."
private const val SIMPLE = "airflow.timetables.simple."

class ScheduleTest {
  @Test
  @DisplayName("cron is the expression and the timezone, and each option is written only when set")
  fun cron() {
    assertEquals(
      form(TRIGGER + "CronTriggerTimetable", "expression" to "0 3 * * *", "timezone" to "UTC"),
      wire(Schedules.cron("0 3 * * *", "UTC")),
    )
    assertEquals(
      form(
        TRIGGER + "CronTriggerTimetable",
        "expression" to "@daily",
        "timezone" to "Europe/Amsterdam",
        "interval" to 3600.0,
        "run_immediately" to 7200.0,
      ),
      wire(Schedules.cron("@daily", "Europe/Amsterdam") { it.interval(Duration.ofHours(1)).runImmediately(Duration.ofHours(2)) }),
    )
    assertEquals(
      form(TRIGGER + "CronTriggerTimetable", "expression" to "0 3 * * *", "timezone" to "UTC", "run_immediately" to true),
      wire(Schedules.cron("0 3 * * *", "UTC") { it.runImmediately(true) }),
    )
    assertEquals(
      form(TRIGGER + "CronTriggerTimetable", "expression" to "0 3 * * *", "timezone" to "UTC", "run_immediately" to false),
      wire(Schedules.cron("0 3 * * *", "UTC") { it.runImmediately(false) }),
    )
  }

  @Test
  @DisplayName("the last call of runImmediately wins, whichever overload it is")
  fun lastRunImmediatelyWins() {
    val kwargs = { timetable: Timetable -> ((wire(timetable) as Map<*, *>)["__kwargs"] as Map<*, *>)["run_immediately"] }

    assertEquals(true, kwargs(Schedules.cron("@daily", "UTC") { it.runImmediately(Duration.ofSeconds(5)).runImmediately(true) }))
    assertEquals(5.0, kwargs(Schedules.cron("@daily", "UTC") { it.runImmediately(true).runImmediately(Duration.ofSeconds(5)) }))
  }

  @Test
  @DisplayName("a timezone is sent as typed, so only Airflow refuses a name that is no zone")
  fun timezoneIsNotChecked() {
    listOf("Mars/Olympus", "utc", "EST", "+01:00", "Etc/GMT+1", "UTC ").forEach { timezone ->
      assertEquals(timezone, ((wire(Schedules.cron("@daily", timezone)) as Map<*, *>)["__kwargs"] as Map<*, *>)["timezone"])
    }
  }

  @Test
  @DisplayName("a blank timezone and an expression that is no cron are refused, with the call that was made")
  fun cronErrors() {
    assertEquals("Schedules.cron: timezone cannot be empty", message { Schedules.cron("@daily", "") })
    assertEquals("Schedules.cron: timezone cannot be empty", message { Schedules.cron("@daily", "  ") })
    assertEquals("Schedules.cronDataInterval: timezone cannot be empty", message { Schedules.cronDataInterval("@daily", "") })
    assertEquals("Schedules.multipleCron: timezone cannot be empty", message { Schedules.multipleCron(listOf("@daily"), "") })
    assertEquals("Schedules.cronPartition: timezone cannot be empty", message { Schedules.cronPartition("@daily", "") })
    val text = { call: String, expression: String ->
      "$call: expression \"$expression\" is not a cron expression or a preset (@hourly, @daily, @weekly, @monthly, @quarterly, @yearly, " +
        "@midnight, @annually); a schedule the scheduler cannot parse would leave the Dag unschedulable"
    }
    assertEquals(text("Schedules.cron", "every day"), message { Schedules.cron("every day", "UTC") })
    assertEquals(text("Schedules.cron", ""), message { Schedules.cron("", "UTC") })
    assertEquals(text("Schedules.cron", "@bogus"), message { Schedules.cron("@bogus", "UTC") })
    assertEquals(text("Schedules.cronDataInterval", "x"), message { Schedules.cronDataInterval("x", "UTC") })
    assertEquals(text("Schedules.multipleCron", "x"), message { Schedules.multipleCron(listOf("@daily", "x"), "UTC") })
    assertEquals(text("Schedules.cronPartition", "x"), message { Schedules.cronPartition("x", "UTC") })
  }

  @Test
  @DisplayName("every preset, five and six fields and croniter's qualifiers are accepted as cron")
  fun cronShapes() {
    listOf(
      "@hourly",
      "@daily",
      "@weekly",
      "@monthly",
      "@quarterly",
      "@yearly",
      "@midnight",
      "@annually",
      "0 0 * * *",
      "30 3 * * MON-FRI 15",
      "0 0 * * MON#2",
    ).forEach { Schedules.cron(it, "UTC") }
  }

  @Test
  @DisplayName("cronDataInterval, multipleCron and cronPartition write the keys Airflow reads")
  fun otherCrons() {
    assertEquals(
      form(INTERVAL + "CronDataIntervalTimetable", "expression" to "30 6 1 * *", "timezone" to "UTC"),
      wire(Schedules.cronDataInterval("30 6 1 * *", "UTC")),
    )
    assertEquals(
      form(
        TRIGGER + "MultipleCronTriggerTimetable",
        "crons" to listOf("0 1 * * *", "0 13 * * *"),
        "timezone" to "Asia/Tokyo",
        "interval" to 60.0,
        "run_immediately" to false,
      ),
      wire(
        Schedules.multipleCron(
          listOf("0 1 * * *", "0 13 * * *"),
          "Asia/Tokyo",
        ) { it.interval(Duration.ofMinutes(1)).runImmediately(false) },
      ),
    )
    assertEquals(
      form(TRIGGER + "MultipleCronTriggerTimetable", "crons" to listOf("@daily"), "timezone" to "UTC"),
      wire(Schedules.multipleCron(listOf("@daily"), "UTC")),
    )
    assertEquals(
      form(TRIGGER + "CronPartitionTimetable", "cron" to "0 0 * * *", "timezone" to "UTC"),
      wire(Schedules.cronPartition("0 0 * * *", "UTC")),
    )
    assertEquals(
      form(
        TRIGGER + "CronPartitionTimetable",
        "cron" to "0 0 * * *",
        "timezone" to "UTC",
        "run_offset" to -1,
        "run_immediately" to true,
        "key_format" to "%Y-%m-%d",
      ),
      wire(Schedules.cronPartition("0 0 * * *", "UTC") { it.runOffset(-1).runImmediately(true).keyFormat("%Y-%m-%d") }),
    )
    assertEquals(
      0,
      ((wire(Schedules.cronPartition("@daily", "UTC") { it.runOffset(0) }) as Map<*, *>)["__kwargs"] as Map<*, *>)["run_offset"],
    )
    assertEquals(
      3600.0,
      (
        (
          wire(
            Schedules.cronPartition("@daily", "UTC") {
              it.runImmediately(Duration.ofHours(1))
            },
          ) as Map<*, *>
        )["__kwargs"] as Map<*, *>
      )["run_immediately"],
    )
  }

  @Test
  @DisplayName("multipleCron with no expression is refused")
  fun multipleCronEmpty() {
    assertEquals(
      "Schedules.multipleCron: expressions needs at least one cron expression",
      message {
        Schedules.multipleCron(emptyList(), "UTC")
      },
    )
  }

  @Test
  @DisplayName("delta and deltaDataInterval are written in seconds, with a fraction")
  fun deltas() {
    assertEquals(form(TRIGGER + "DeltaTriggerTimetable", "delta" to 21600.0), wire(Schedules.delta(Duration.ofHours(6))))
    assertEquals(
      form(TRIGGER + "DeltaTriggerTimetable", "delta" to 21600.0, "interval" to 3600.0),
      wire(Schedules.delta(Duration.ofHours(6), Duration.ofHours(1))),
    )
    assertEquals(form(INTERVAL + "DeltaDataIntervalTimetable", "delta" to 86400.0), wire(Schedules.deltaDataInterval(Duration.ofDays(1))))
    assertEquals(form(TRIGGER + "DeltaTriggerTimetable", "delta" to 5.01E-7), wire(Schedules.delta(Duration.ofNanos(501))))
    assertEquals(form(TRIGGER + "DeltaTriggerTimetable", "delta" to 1.5), wire(Schedules.delta(Duration.ofMillis(1500))))
    assertEquals(
      form(TRIGGER + "DeltaTriggerTimetable", "delta" to 86399999999.0),
      wire(
        Schedules.delta(
          Duration
            .ofDays(999_999_999L)
            .dividedBy(999_999_999L)
            .multipliedBy(1)
            .plusSeconds(86399999999L - 86400),
        ),
      ),
    )
  }

  @Test
  @DisplayName("a delta that is zero or negative is refused")
  fun deltaErrors() {
    assertEquals("Schedules.delta: delta must be positive, got PT0S", message { Schedules.delta(Duration.ZERO) })
    assertEquals("Schedules.delta: delta must be positive, got PT-1S", message { Schedules.delta(Duration.ofSeconds(-1)) })
    assertEquals("Schedules.delta: delta must be positive, got PT0S", message { Schedules.delta(Duration.ZERO, Duration.ofHours(1)) })
    assertEquals("Schedules.deltaDataInterval: delta must be positive, got PT0S", message { Schedules.deltaDataInterval(Duration.ZERO) })
  }

  @Test
  @DisplayName("a delta that Airflow rounds to no microsecond is refused, and the first one it keeps is not")
  fun deltaBelowAMicrosecond() {
    // Airflow reads the seconds as timedelta(seconds=x), which rounds half to even: 500 ns is 0 and 501 ns is 1 microsecond.
    listOf(1L, 400L, 500L).forEach { nanos ->
      val got = "PT0.${nanos.toString().padStart(9, '0').trimEnd('0')}S"
      assertEquals("Schedules.delta: delta must be at least a microsecond, got $got", message { Schedules.delta(Duration.ofNanos(nanos)) })
      assertEquals(
        "Schedules.delta: delta must be at least a microsecond, got $got",
        message { Schedules.delta(Duration.ofNanos(nanos), Duration.ofHours(1)) },
      )
      assertEquals(
        "Schedules.deltaDataInterval: delta must be at least a microsecond, got $got",
        message { Schedules.deltaDataInterval(Duration.ofNanos(nanos)) },
      )
    }
    Schedules.delta(Duration.ofNanos(501))
    Schedules.delta(Duration.ofNanos(1000))
    Schedules.delta(Duration.ofSeconds(1, 1))
  }

  @Test
  @DisplayName("events are sorted by instant, keep duplicates and offsets, and are written as Python's isoformat writes them")
  fun events() {
    val dates =
      listOf(
        OffsetDateTime.of(2030, 3, 1, 9, 30, 0, 0, ZoneOffset.UTC),
        OffsetDateTime.of(2030, 1, 15, 0, 0, 0, 0, ZoneOffset.UTC),
        OffsetDateTime.of(2030, 2, 1, 12, 0, 0, 0, ZoneOffset.ofHoursMinutes(5, 30)),
        OffsetDateTime.of(2030, 1, 15, 0, 0, 0, 0, ZoneOffset.UTC),
      )

    assertEquals(
      form(
        "airflow.timetables.events.EventsTimetable",
        "event_dates" to
          listOf("2030-01-15T00:00:00+00:00", "2030-01-15T00:00:00+00:00", "2030-02-01T12:00:00+05:30", "2030-03-01T09:30:00+00:00"),
        "restrict_to_events" to true,
        "description" to "Match days",
      ),
      wire(Schedules.events(dates) { it.restrictToEvents(true).description("Match days") }),
    )
  }

  @Test
  @DisplayName("an offset with seconds is written with them, as Python's isoformat writes it, and Airflow reads it back")
  fun eventsOffsetSeconds() {
    val dates =
      listOf(
        OffsetDateTime.of(2030, 1, 1, 0, 0, 0, 0, ZoneOffset.ofHoursMinutesSeconds(5, 30, 15)),
        OffsetDateTime.of(2030, 1, 2, 0, 0, 0, 0, ZoneOffset.ofHoursMinutesSeconds(-5, -30, -15)),
        OffsetDateTime.of(2030, 1, 3, 0, 0, 0, 0, ZoneOffset.ofHours(18)),
      )

    assertEquals(
      listOf("2030-01-01T00:00:00+05:30:15", "2030-01-02T00:00:00-05:30:15", "2030-01-03T00:00:00+18:00"),
      ((wire(Schedules.events(dates)) as Map<*, *>)["__kwargs"] as Map<*, *>)["event_dates"],
    )
  }

  @Test
  @DisplayName("an empty list, microseconds, nanoseconds and the first and last years are written as Python writes them")
  fun eventsEdges() {
    val dates = { list: List<OffsetDateTime> -> ((wire(Schedules.events(list)) as Map<*, *>)["__kwargs"] as Map<*, *>)["event_dates"] }

    assertEquals(emptyList<String>(), dates(emptyList()))
    assertEquals(listOf("2030-01-01T00:00:00.000001+00:00"), dates(listOf(OffsetDateTime.of(2030, 1, 1, 0, 0, 0, 1000, ZoneOffset.UTC))))
    assertEquals(
      listOf("2030-01-01T00:00:00.123456+00:00"),
      dates(listOf(OffsetDateTime.of(2030, 1, 1, 0, 0, 0, 123_456_789, ZoneOffset.UTC))),
    )
    assertEquals(listOf("2030-01-01T00:00:00+00:00"), dates(listOf(OffsetDateTime.of(2030, 1, 1, 0, 0, 0, 999, ZoneOffset.UTC))))
    assertEquals(listOf("0001-01-01T00:00:00+00:00"), dates(listOf(OffsetDateTime.of(1, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC))))
    assertEquals(listOf("9999-12-31T23:59:59-05:00"), dates(listOf(OffsetDateTime.of(9999, 12, 31, 23, 59, 59, 0, ZoneOffset.ofHours(-5)))))
    assertEquals(
      "Schedules.events: dates[1] is in the year 10000, but Python takes the years 1 to 9999",
      message {
        Schedules.events(
          listOf(OffsetDateTime.of(2030, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC), OffsetDateTime.of(10000, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC)),
        )
      },
    )
    assertEquals(
      "Schedules.events: dates[0] is in the year 0, but Python takes the years 1 to 9999",
      message { Schedules.events(listOf(OffsetDateTime.of(0, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC))) },
    )
  }

  @Test
  @DisplayName("once, continuous, none and partitionedAtRuntime are the timetables that take no argument")
  fun noArguments() {
    assertEquals(form(SIMPLE + "OnceTimetable"), wire(Schedules.once()))
    assertEquals(form(SIMPLE + "ContinuousTimetable"), wire(Schedules.continuous()))
    assertEquals(null, wire(Schedules.none()))
    assertEquals(form(SIMPLE + "PartitionedAtRuntime"), wire(Schedules.partitionedAtRuntime()))
  }

  private fun timetableOf(dag: DagDef): Any? = serializeDag(dag, "", ".")["timetable"]

  /** What Python stores for a Dag with no schedule, which the recorded payloads of the runtimes are validated against. */
  private val storedNull = mapOf("__type" to "airflow.timetables.simple.NullTimetable", "__var" to emptyMap<String, Any?>())

  @Test
  @DisplayName("a schedule string is sent as typed, a timetable as its form, and none as the stored NullTimetable")
  fun dagSchedule() {
    assertEquals("@daily", timetableOf(DagDef("d").schedule("@daily")))
    assertEquals("@daily", timetableOf(DagDef("d").config("schedule", "@daily")))
    assertEquals(wire(Schedules.cron("0 3 * * *", "UTC")), timetableOf(DagDef("d").schedule(Schedules.cron("0 3 * * *", "UTC"))))
    assertEquals(wire(Schedules.once()), timetableOf(DagDef("d").config("schedule", Schedules.once())))
    assertEquals(storedNull, timetableOf(DagDef("d").schedule(Schedules.none())))
    assertEquals(storedNull, timetableOf(DagDef("d")))
  }

  @Test
  @DisplayName("the last schedule call wins, whichever overload it is")
  fun lastScheduleWins() {
    assertEquals("@daily", timetableOf(DagDef("d").schedule(Schedules.once()).schedule("@daily")))
    assertEquals(wire(Schedules.once()), timetableOf(DagDef("d").schedule("@daily").schedule(Schedules.once())))
  }

  @Test
  @DisplayName("config schedule takes a String or a Timetable and refuses any other value on the call")
  fun configSchedule() {
    assertEquals("Dag config 'schedule' takes a String or a Timetable, not Integer", message { DagDef("d").config("schedule", 5) })
    assertEquals(
      "Dag config 'schedule' takes a String or a Timetable, not ArrayList",
      message {
        DagDef("d").config("schedule", arrayListOf<String>())
      },
    )
    assertEquals("Value for Dag config key 'schedule' must not be null", message { DagDef("d").config("schedule", null) })
    val own = object : Timetable {}
    assertEquals(
      "Dag config 'schedule' takes a Timetable that Schedules or Python.timetableRef built; ${own.javaClass.name} is not one",
      message { DagDef("d").schedule(own) },
    )
  }

  @Test
  @DisplayName("a blank schedule string is refused when the Dag is serialized, for this Dag alone, not when it is built")
  fun blankSchedule() {
    listOf("", " ", "  \t").forEach { blank ->
      val dag = DagDef("d").schedule(blank)
      assertEquals(
        "Schedule '$blank' of Dag 'd' is not a cron expression or a preset " +
          "(@hourly, @daily, @weekly, @monthly, @quarterly, @yearly, @midnight, " +
          "@annually, @once, @continuous); a schedule the scheduler cannot parse would leave the Dag unschedulable",
        message { timetableOf(dag) },
      )
    }
  }

  @Test
  @DisplayName("a schedule string has the shapes Airflow accepts: croniter's aliases and 5 to 7 fields, and core's presets by case")
  fun cronShapesAreCronitersShapes() {
    // each answered by croniter 8 after core's cron_presets, with values left out: only the shape is Java's to check
    val accepted =
      listOf(
        "@DAILY",
        "@Midnight",
        "@Annually",
        "@Hourly",
        "@quarterly",
        " 0 0 * * *",
        "0 0 * * * ",
        "0\t0\n*\r*\u000C*",
        "0 0 * * * * *",
        "0  0  * * *",
        "0 0 * * * *",
        "*/5 * * * *",
        "0 0 L * *",
        "0 0 * * mon-fri",
        "0 0 * * 5#2",
        "0 0 ? * *",
        // the shape of a cron expression; croniter checks the values when Airflow parses the Dag
        "99 99 99 99 99",
      )
    val refused =
      listOf(
        "@QUARTERLY",
        "@Quarterly",
        " @daily",
        "@daily ",
        "@reboot",
        "0 0 * * * * * *",
        "* * * *",
        "0 0 * * *\u00a0",
        "0\u00a00 * * *",
        "",
        " ",
        "every tuesday",
      )

    accepted.forEach { assertEquals(it, timetableOf(DagDef("d").schedule(it))) }
    refused.forEach { assertEquals(true, message { timetableOf(DagDef("d").schedule(it)) }!!.startsWith("Schedule '$it' of Dag 'd'"), it) }
    accepted.forEach { Schedules.cron(it, "UTC") }
    // "@once" is a schedule string, but croniter does not read it as an expression
    (refused + "@once").forEach { assertEquals(true, message { Schedules.cron(it, "UTC") }!!.startsWith("Schedules.cron: expression"), it) }
  }

  @Test
  @DisplayName("a schedule string that is no cron expression or preset is refused when the Dag is written")
  fun badScheduleString() {
    assertEquals(
      "Schedule 'every day' of Dag 'd' is not a cron expression or a preset " +
        "(@hourly, @daily, @weekly, @monthly, @quarterly, @yearly, @midnight, " +
        "@annually, @once, @continuous); a schedule the scheduler cannot parse would leave the Dag unschedulable",
      message { timetableOf(DagDef("d").schedule("every day")) },
    )
  }

  @Test
  @DisplayName("a continuous Dag may set max_active_runs to at most 1, for the string and for the builder, and leaves unset to Airflow")
  fun continuousNeedsOneRun() {
    val text = { name: String ->
      "Dag 'd' schedule is $name, which allows at most 1 active Dag run at a time; set max_active_runs to 1 or less"
    }

    assertEquals(text("\"@continuous\""), message { timetableOf(DagDef("d").schedule("@continuous").config("max_active_runs", 2)) })
    assertEquals(
      text("Schedules.continuous()"),
      message {
        timetableOf(DagDef("d").schedule(Schedules.continuous()).config("max_active_runs", 16))
      },
    )
    assertEquals("@continuous", timetableOf(DagDef("d").schedule("@continuous").config("max_active_runs", 1)))
    // Python and Airflow refuse only a value above the limit; an unset one takes Airflow's configured default, which it checks
    assertEquals("@continuous", timetableOf(DagDef("d").schedule("@continuous")))
    assertEquals("@continuous", timetableOf(DagDef("d").schedule("@continuous").config("max_active_runs", 0)))
    assertEquals("@continuous", timetableOf(DagDef("d").schedule("@continuous").config("max_active_runs", 1L)))
    assertEquals(wire(Schedules.continuous()), timetableOf(DagDef("d").schedule(Schedules.continuous())))
    assertEquals(wire(Schedules.continuous()), timetableOf(DagDef("d").schedule(Schedules.continuous()).config("max_active_runs", 1)))
    timetableOf(DagDef("d").schedule("@daily").config("max_active_runs", 4))
  }

  @Test
  @DisplayName("catchup needs a start_date for every timetable that creates runs, and for no other")
  fun catchupNeedsStartDate() {
    val text = "Dag 'd' sets catchup to true, which needs a start_date to catch up from; set start_date"
    val catchup = { dag: DagDef -> dag.config("catchup", true) }

    assertEquals(text, message { timetableOf(catchup(DagDef("d").schedule("@daily"))) })
    assertEquals(text, message { timetableOf(catchup(DagDef("d").schedule(Schedules.cron("@daily", "UTC")))) })
    assertEquals(text, message { timetableOf(catchup(DagDef("d").schedule(Schedules.once()))) })
    assertEquals(text, message { timetableOf(catchup(DagDef("d").schedule(Schedules.delta(Duration.ofHours(1))))) })
    timetableOf(catchup(DagDef("d")))
    timetableOf(catchup(DagDef("d").schedule(Schedules.none())))
    timetableOf(catchup(DagDef("d").schedule(Schedules.partitionedAtRuntime())))
    timetableOf(catchup(DagDef("d").schedule("@daily")).config("start_date", OffsetDateTime.parse("2026-01-01T00:00:00Z")))
    timetableOf(DagDef("d").schedule("@daily").config("catchup", false))
  }
}
