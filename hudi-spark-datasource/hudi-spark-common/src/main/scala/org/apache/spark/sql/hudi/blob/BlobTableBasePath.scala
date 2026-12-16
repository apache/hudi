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

package org.apache.spark.sql.hudi.blob

import org.apache.hudi.{HoodieBaseRelation, HoodieFileIndex}
import org.apache.hudi.common.table.HoodieTableMetaClient

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, ExprId}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Union}
import org.apache.spark.sql.execution.adaptive.LogicalQueryStage
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}

/**
 * The base path of the Hudi table that produces a blob column, found by following the column's exprId through
 * aliases, adaptive query stages and unions (whose branches must agree) to a Hudi relation.
 */
object BlobTableBasePath {

  /** @return the base path of the Hudi table `attr` comes from, or None if unknown or ambiguous */
  def resolve(plan: LogicalPlan, attr: Attribute): Option[String] =
    resolveTables(plan, attr.exprId).flatMap { tables =>
      val paths = tables.flatten.map(_.getBasePath.toString).distinct
      if (tables.forall(_.isDefined) && paths.size == 1) paths.headOption else None
    }

  private def resolveTables(plan: LogicalPlan, exprId: ExprId): Option[Seq[Option[HoodieTableMetaClient]]] = plan match {
    case lr: LogicalRelation =>
      if (lr.output.exists(_.exprId == exprId)) Some(Seq(hudiMetaClient(lr))) else None

    case stage: LogicalQueryStage =>
      resolveTables(stage.logicalPlan, exprId)

    case union: Union =>
      val index = union.output.indexWhere(_.exprId == exprId)
      if (index < 0) {
        None
      } else {
        Some(union.children.flatMap { child =>
          resolveTables(child, child.output(index).exprId).getOrElse(Seq(None))
        })
      }

    case node =>
      aliasedAttribute(node, exprId) match {
        case Some(source) =>
          node.children match {
            case Seq(child) => resolveTables(child, source.exprId)
            case _ => None
          }
        case None =>
          node.children.filter(_.outputSet.exists(_.exprId == exprId)) match {
            case Seq(child) => resolveTables(child, exprId)
            case _ => None
          }
      }
  }

  private def aliasedAttribute(node: LogicalPlan, exprId: ExprId): Option[Attribute] =
    node.expressions.collectFirst {
      case a @ Alias(source: Attribute, _) if a.exprId == exprId => source
    }

  private def hudiMetaClient(lr: LogicalRelation): Option[HoodieTableMetaClient] = lr.relation match {
    case fs: HadoopFsRelation => fs.location match {
      case fileIndex: HoodieFileIndex => Some(fileIndex.metaClient)
      case _ => None
    }
    case rel: HoodieBaseRelation => Some(rel.metaClient)
    case _ => None
  }
}
