package org.apache.flink.table.planner.delegation

import org.apache.flink.table.catalog.ResolvedCatalogBaseTable
import org.apache.flink.table.planner.plan.nodes.physical.stream.{StreamPhysicalCalc, StreamPhysicalSink, StreamPhysicalTableSourceScan, StreamPhysicalWatermarkAssigner}
import org.apache.flink.table.planner.plan.schema.TableSourceTable

import org.apache.calcite.rel.RelNode
import org.apache.calcite.rex._
import org.slf4j.{Logger, LoggerFactory}

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicLong

import scala.collection.JavaConverters._
import scala.collection.mutable

object SharingIdentifier {

  private val LOGGER: Logger = LoggerFactory.getLogger("org.apache.fink.queryflow")

  // Gives every node type we don't handle yet a different number, so it never matches anything.
  private val unknownCounter = new AtomicLong()

  def analyze(root: RelNode) = {
    val hashes = mutable.Map[RelNode, String]()
    computeHashes(root, hashes)
    walk(root, hashes)
  }

  def sha256(input: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(input.getBytes(StandardCharsets.UTF_8))
      .map(b => f"${b & 0xff}%02x")
      .mkString

  def walk(rel: RelNode, hashes: mutable.Map[RelNode, String], depth: Int = 0): Unit = {
    val indent = "  " * depth
    LOGGER.info(s"$indent${rel.getClass.getSimpleName} (${hashes(rel).take(12)})")
    // LOGGER.info(s"$indent  key: ${nodeKey(rel)}")
    rel.getInputs.forEach(child => walk(child, hashes, depth + 1))
  }

  def computeHashes(rel: RelNode, hashes: mutable.Map[RelNode, String]): String = {
    val childHashes =
      rel.getInputs.asScala.map(child => computeHashes(child, hashes)).mkString(",")
    val relHash = sha256(s"${nodeKey(rel)} | children=[${childHashes}]")
    hashes.put(rel, relHash)
    relHash
  }

  def nodeKey(rel: RelNode): String = rel match {
    case scan: StreamPhysicalTableSourceScan => scanKey(scan)
    case wa: StreamPhysicalWatermarkAssigner => watermarkKey(wa)
    case calc: StreamPhysicalCalc => calcKey(calc)
    case sink: StreamPhysicalSink => sinkKey(sink)
    case other => s"Unknown(${other.getClass.getSimpleName} | #${unknownCounter.incrementAndGet()})"
  }

  def scanKey(scan: StreamPhysicalTableSourceScan): String = {
    val table = scan.getTable.unwrap(classOf[TableSourceTable])
    val opts = table.contextResolvedTable
      .getResolvedTable[ResolvedCatalogBaseTable[_]]
      .getOptions
      .asScala
      .toSeq
      .sortBy(_._1)
      .map { case (k, v) => s"$k=$v" }
      .mkString(",")
    val types = scan.getRowType.getFieldList.asScala
      .map(field => field.getType.getFullTypeString)
      .mkString(",")
    val specs = table.getSpecDigests.asScala.mkString(",")
    s"Scan(opts=[$opts] | types=[$types] | specs=[$specs])"
  }

  def watermarkKey(wa: StreamPhysicalWatermarkAssigner): String =
    s"Watermark(rowtime=${wa.rowtimeFieldIndex} | expr=${rexKey(wa.watermarkExpr)})"

  def calcKey(calc: StreamPhysicalCalc): String = {
    val program = calc.getProgram
    val where = Option(program.getCondition)
      .map(c => rexKey(program.expandLocalRef(c)))
      .getOrElse("none")
    val out = program.getProjectList.asScala
      .map(p => rexKey(program.expandLocalRef(p)))
      .mkString(", ")
    s"Calc(where=$where | out=[$out])"
  }

  def sinkKey(sink: StreamPhysicalSink): String =
    s"Sink(table=${sink.contextResolvedTable.getIdentifier.asSummaryString})"

  def rexKey(rex: RexNode): String = rex match {
    case r: RexInputRef =>
      s"in(${r.getIndex}:${r.getType.getFullTypeString})"
    case l: RexLiteral =>
      s"lit(${l.getValue}:${l.getType.getFullTypeString})"
    case f: RexFieldAccess =>
      s"field(${rexKey(f.getReferenceExpr)}.${f.getField.getIndex}:${f.getType.getFullTypeString})"
    case c: RexCall =>
      val operands = c.getOperands.asScala.map(rexKey).mkString(", ")
      s"${c.getOperator.getName}:${c.getType.getFullTypeString}($operands)"
    case other =>
      s"UNKNOWN(${other.getClass.getSimpleName})"
  }
}
