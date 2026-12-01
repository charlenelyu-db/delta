/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.delta.kernel.defaults

import java.math.{BigDecimal => JBigDecimal}
import java.time.LocalDateTime
import java.time.ZoneOffset.UTC

import io.delta.golden.GoldenTableUtils.goldenTablePath
import io.delta.kernel.defaults.utils.{ExpressionTestUtils, TestUtils}
import io.delta.kernel.expressions.{Literal, Predicate}
import io.delta.kernel.expressions.Literal._
import io.delta.kernel.internal.InternalScanFileUtils
import io.delta.kernel.types.{DataType, DecimalType}

import org.scalatest.funsuite.AnyFunSuite

/** Data skipping on tables whose columns went through a type widening change. */
class TypeWideningDataSkippingSuite extends AnyFunSuite with TestUtils with ExpressionTestUtils {

  private def scanFilePaths(tablePath: String, filter: Option[Predicate] = None): Set[String] = {
    val builder = latestSnapshot(tablePath).getScanBuilder()
    val scan = filter.map(builder.withFilter).getOrElse(builder).build()
    collectScanFileRows(scan).map(InternalScanFileUtils.getFilePath).toSet
  }

  private def checkScanFiles(
      tablePath: String,
      filterToExpectedFiles: Seq[(Predicate, Set[String])]): Unit = {
    filterToExpectedFiles.foreach { case (filter, expectedFiles) =>
      assert(scanFilePaths(tablePath, Some(filter)) === expectedFiles, s"filter: $filter")
    }
  }

  test("float -> double: files written before the type change are not skipped wrongly") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.sql(
        s"""CREATE TABLE delta.`$path` (x FLOAT, y DOUBLE) USING delta
           |TBLPROPERTIES ('delta.enableTypeWidening' = 'true')""".stripMargin)
      // This file's stats record x as the float's shortest decimal string "1.1", while its
      // data now reads as the widened double 1.100000023841858.
      spark.sql(s"INSERT INTO delta.`$path` VALUES (CAST(1.1 AS FLOAT), 1.1D)")
      val oldFiles = scanFilePaths(path)
      spark.sql(s"ALTER TABLE delta.`$path` CHANGE COLUMN x TYPE DOUBLE")
      spark.sql(s"INSERT INTO delta.`$path` VALUES (0.5D, 0.5D)")
      val newFiles = scanFilePaths(path) -- oldFiles
      assert(oldFiles.size === 1 && newFiles.size === 1)

      val widenedFloat = 1.1f.toDouble
      assert(widenedFloat === 1.100000023841858d)

      checkScanFiles(
        path,
        Seq(
          // Files written before the type change must be kept.
          greaterThan(col("x"), ofDouble(1.1)) -> oldFiles,
          equals(col("x"), ofDouble(widenedFloat)) -> oldFiles,
          greaterThanOrEqual(col("x"), ofDouble(widenedFloat)) -> oldFiles,
          not(equals(col("x"), ofDouble(1.1))) -> (oldFiles ++ newFiles),
          // Bounds more than a float ULP from the literal still skip files, whether they were
          // written before or after the type change.
          equals(col("x"), ofDouble(0.5)) -> newFiles,
          greaterThan(col("x"), ofDouble(1.2)) -> Set.empty,
          lessThan(col("x"), ofDouble(0.4)) -> Set.empty,
          // Null count skipping is unaffected.
          isNull(col("x")) -> Set.empty,
          isNotNull(col("x")) -> (oldFiles ++ newFiles),
          // Columns without a type change keep exact min/max skipping.
          greaterThan(col("y"), ofDouble(1.1)) -> Set.empty,
          equals(col("y"), ofDouble(1.1)) -> oldFiles,
          equals(col("y"), ofDouble(widenedFloat)) -> Set.empty))
    }
  }

  // (column, value in the file written before the type change as it reads now, value in the
  // file written after it) for the golden table, which widens every column at version 2.
  private val goldenTableValues: Seq[(String, DataType => Literal, DataType => Literal)] = Seq(
    ("byte_long", _ => ofLong(1L), _ => ofLong(Long.MaxValue)),
    ("int_long", _ => ofLong(2L), _ => ofLong(Long.MaxValue)),
    ("float_double", _ => ofDouble(3.4f.toDouble), _ => ofDouble(1.234567890123)),
    ("byte_double", _ => ofDouble(5.0), _ => ofDouble(1.234567890123)),
    ("short_double", _ => ofDouble(6.0), _ => ofDouble(1.234567890123)),
    ("int_double", _ => ofDouble(7.0), _ => ofDouble(1.234567890123)),
    ("decimal_decimal_same_scale", decimal("123.45"), decimal("12345678901234.56")),
    ("decimal_decimal_greater_scale", decimal("67.89"), decimal("12345678901.23456")),
    ("byte_decimal", decimal("1"), decimal("123.4")),
    ("short_decimal", decimal("2"), decimal("12345.6")),
    ("int_decimal", decimal("3"), decimal("1234567890.1")),
    ("long_decimal", decimal("4"), decimal("123456789012345678.9")),
    (
      "date_timestamp_ntz",
      _ => timestampNtz("2024-09-09T00:00:00"),
      _ => timestampNtz("2024-09-09T12:34:56.123456")))

  private def decimal(value: String)(dataType: DataType): Literal = {
    val dt = dataType.asInstanceOf[DecimalType]
    ofDecimal(new JBigDecimal(value).setScale(dt.getScale), dt.getPrecision, dt.getScale)
  }

  private def timestampNtz(value: String): Literal = {
    val ts = LocalDateTime.parse(value)
    ofTimestampNtz(ts.toEpochSecond(UTC) * 1000000L + ts.getNano / 1000)
  }

  goldenTableValues.foreach { case (colName, oldValue, newValue) =>
    test(s"type widening golden table: data skipping on $colName") {
      val path = goldenTablePath("type-widening")
      val allFiles = scanFilePaths(path)
      // Version 0 adds the file written before the type changes, version 2 adds one after.
      val oldFiles = allFiles.filter(_.contains("1045efe0-45bb-4b99-9f83-5ffa04a63ab2"))
      val newFiles = allFiles -- oldFiles
      assert(oldFiles.size === 1 && newFiles.size === 1)

      val dataType = latestSnapshot(path).getSchema.get(colName).getDataType
      checkScanFiles(
        path,
        Seq(
          equals(col(colName), oldValue(dataType)) -> oldFiles,
          equals(col(colName), newValue(dataType)) -> newFiles))
    }
  }
}
