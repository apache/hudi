# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

FROM quay.io/jupyter/minimal-notebook:python-3.12@sha256:5b868d38f2b454cb22abb077052d341d3d7aeec2315c296c44de3b1278425782

RUN python -m pip install --no-cache-dir pyspark-client==4.1.3 pyarrow==18.1.0
COPY trips.ipynb /home/jovyan/examples/trips.ipynb
COPY seed-notebook.sh /usr/local/bin/before-notebook.d/10-seed-notebook.sh
CMD ["start-notebook.py", "--ServerApp.root_dir=/home/jovyan/work"]
