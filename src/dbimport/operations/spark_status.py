# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Status of the running Spark application, read in the driver."""

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark import SparkContext


def count_executors(spark_context: "SparkContext") -> int:
    """Return the number of executors the Spark application has used,
    active and finished, without the driver, as the allexecutors endpoint
    of the Spark UI lists them.

    Reads the status store of the driver, which is internal to Spark; py4j
    raises Py4JError on a Spark version without it.
    """
    executors = spark_context._jsc.sc().statusStore().executorList(False).iterator()
    count = 0
    while executors.hasNext():
        if executors.next().id() != "driver":
            count += 1
    return count
