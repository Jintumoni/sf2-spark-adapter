/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.astar.sf2;

import org.apache.spark.sql.connector.read.Batch;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.types.StructType;

public class SF2Scan implements Scan, Batch {
  private final StructType schema;
  SF2Scan(StructType schema) {
    this.schema = schema;
  }
  @Override
  public StructType readSchema() {
    return this.schema;
  }

  @Override
  public Batch toBatch() {
    return this;
  }

  @Override
  public InputPartition[] planInputPartitions() {
    System.out.println("<SF2Scan> planning partitions");
    return new InputPartition[] {
      new SF2InputPartitions()
    };
  }

  @Override
  public PartitionReaderFactory createReaderFactory() {
    System.out.println("<SF2Scan> inside partitionReaderFactory ");
    return new SF2PartitionReaderFactory(this.schema);
  }
}
