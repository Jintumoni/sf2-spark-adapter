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

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.types.StructType;

import java.io.IOException;
import java.util.Random;

public class SF2PartitionReader implements PartitionReader<InternalRow> {
  private final StructType schema;
  private final int TOTAL_RECORDS = 100;
  private int recordsConsumed = 0;
  private final Random random;
  SF2PartitionReader(StructType schema) {
    this.schema = schema;
    this.random = new Random();
  }

  @Override
  public boolean next() throws IOException {
    if (recordsConsumed < TOTAL_RECORDS) {
      recordsConsumed += 1;
      return true;
    }
    else {
      return false;
    }
  }

  @Override
  public InternalRow get() {
    Object[] values = new Object[schema.fields().length];
    values[0] = this.random.nextInt(100) + 1;
    return new GenericInternalRow(values);
  }

  @Override
  public void close() throws IOException {

  }
}
