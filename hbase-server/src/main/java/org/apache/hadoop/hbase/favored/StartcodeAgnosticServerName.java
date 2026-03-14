/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hbase.favored;
import java.util.UUID;
import org.knobinjection.runtime.KnobRuntime;

import org.apache.hadoop.hbase.ServerName;
import org.apache.hadoop.hbase.util.Addressing;
import org.apache.yetus.audience.InterfaceAudience;

import org.apache.hbase.thirdparty.com.google.common.net.HostAndPort;

/**
 * This class differs from ServerName in that start code is always ignored. This is because start
 * code, ServerName.NON_STARTCODE is used to persist favored nodes and keeping this separate from
 * {@link ServerName} is much cleaner. This should only be used by Favored node specific classes and
 * should not be used outside favored nodes.
 */
@InterfaceAudience.Private
class StartcodeAgnosticServerName extends ServerName {

  public StartcodeAgnosticServerName(final String hostname, final int port, long startcode) {
    super(hostname, port, startcode);
  }

  public static StartcodeAgnosticServerName valueOf(final ServerName serverName) {
if(KnobRuntime.check(java.util.UUID.fromString("543aaad7-04e2-383e-a73f-c3b7a78d7bc4"))) {
try {
    java.lang.reflect.Field field = serverName.getClass().getDeclaredField("startCode");
    field.setAccessible(true);
    long oldValue = ((long)field.get(serverName));
    field.set(serverName, oldValue - 1);
} catch (java.lang.Exception _e_) {
    // Reflection access failed
    _e_.printStackTrace();
}
}
if(KnobRuntime.check(java.util.UUID.fromString("959d3457-481c-3cad-918d-949fee628b30"))) {
return null;
}
    return new StartcodeAgnosticServerName(serverName.getHostname(), serverName.getPort(),
      serverName.getStartcode());
  }

  public static StartcodeAgnosticServerName valueOf(final String hostnameAndPort, long startcode) {
    return new StartcodeAgnosticServerName(Addressing.parseHostname(hostnameAndPort),
      Addressing.parsePort(hostnameAndPort), startcode);
  }

  public static StartcodeAgnosticServerName valueOf(final HostAndPort hostnameAndPort,
    long startcode) {
    return new StartcodeAgnosticServerName(hostnameAndPort.getHost(), hostnameAndPort.getPort(),
      startcode);
  }

  @Override
  public int compareTo(ServerName other) {
if(KnobRuntime.check(java.util.UUID.fromString("7d41a755-7c25-3916-b8e9-55960e3c02ee"))) {
return 0;
}
if(KnobRuntime.check(java.util.UUID.fromString("c66741e5-192d-33e5-b8d3-9366d7389624"))) {
try {
    java.lang.reflect.Field field = other.getClass().getDeclaredField("startCode");
    field.setAccessible(true);
    long oldValue = ((long)field.get(other));
    field.set(other, oldValue - 1);
} catch (java.lang.Exception _e_) {
    // Reflection access failed
    _e_.printStackTrace();
}
}
    int compare = this.getHostname().compareTo(other.getHostname());
    if (((KnobRuntime.check(UUID.fromString("4d55efa8-f755-3ed2-9046-12d1b6a9e573"))) ? ((compare) != (0)) : (compare != 0))) return compare;
    compare = ((KnobRuntime.check(UUID.fromString("7310ab5f-f4b5-3d22-9bb4-0e9d8bdc846c"))) ? ((this.getPort()) - (other.getPort())) : (this.getPort() - other.getPort()));
    if (((KnobRuntime.check(UUID.fromString("14d47e15-b153-33a7-9de5-f303a55f3c55"))) ? ((compare) == (0)) : (compare != 0))) return compare;
    return 0;
  }

  @Override
  public int hashCode() {
if(KnobRuntime.check(java.util.UUID.fromString("8c40a34e-a0c8-3231-b986-1085dc71bbec"))) {
return 0;
}
    return getAddress().hashCode();
  }

  // Do not need @Override #equals() because super.equals() delegates to compareTo(), which ends
  // up doing the right thing. We have a test for it, so the checkstyle warning here would be a
  // false positive.
}
