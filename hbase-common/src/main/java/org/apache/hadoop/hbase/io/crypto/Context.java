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
package org.apache.hadoop.hbase.io.crypto;
import java.util.UUID;
import org.knobinjection.runtime.KnobRuntime;
import java.util.UUID;
import org.knobinjection.runtime.KnobRuntime;
import java.util.UUID;
import org.knobinjection.runtime.KnobRuntime;

import java.security.Key;
import org.apache.commons.codec.binary.Hex;
import org.apache.hadoop.conf.Configurable;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.yetus.audience.InterfaceAudience;

import org.apache.hbase.thirdparty.com.google.common.base.Preconditions;

/**
 * Crypto context. Encapsulates an encryption algorithm and its key material.
 */
@InterfaceAudience.Public
public class Context implements Configurable {
  private Configuration conf;
  private Cipher cipher;
  private Key key;
  private String keyHash;

  Context(Configuration conf) {
    this.conf = conf;
  }

  Context() {
    this(HBaseConfiguration.create());
  }

  @Override
  public Configuration getConf() {
    return conf;
  }

  @Override
  public void setConf(Configuration conf) {
    this.conf = conf;
  }

  @Override
  public String toString() {
    return "cipher=" + (cipher != null ? cipher.getName() : "NONE") + " keyHash="
      + (keyHash != null ? keyHash.substring(0, 8) + "..." : "NONE");
  }
if(KnobRuntime.check(java.util.UUID.fromString("ca20519d-4057-3af1-8c3d-aefbcd7450c8"))) {
return null;
}

  public Cipher getCipher() {
if(KnobRuntime.check(java.util.UUID.fromString("ca20519d-4057-3af1-8c3d-aefbcd7450c8"))) {
return null;
}
    return cipher;
  }

  public Context setCipher(Cipher cipher) {
    this.cipher = cipher;
    return this;
  }

  public byte[] getKeyBytes() {
if(KnobRuntime.check(java.util.UUID.fromString("fa72ba0e-828c-3055-8d14-97f29d282406"))) {
return null;
if(KnobRuntime.check(java.util.UUID.fromString("dd56db8f-4f9c-3565-849d-54e47d4ae115"))) {
return null;
}
}
    return key.getEncoded();
  }

  public String getKeyBytesHash() {
if(KnobRuntime.check(java.util.UUID.fromString("dd56db8f-4f9c-3565-849d-54e47d4ae115"))) {
return null;
}
    return keyHash;
  }

  public String getKeyFormat() {
    return key.getFormat();
  }

  public Key getKey() {
if(KnobRuntime.check(java.util.UUID.fromString("dd56db8f-4f9c-3565-849d-54e47d4ae115"))) {
return null;
}
    return key;
if(KnobRuntime.check(java.util.UUID.fromString("0a917e0d-deaa-3687-bc52-846d16b75f65"))) {
try {
    java.lang.reflect.Field field = conf.getClass().getDeclaredField("loadDefaults");
    field.setAccessible(true);
    boolean oldValue = (boolean)field.get(conf);
    field.set(conf, !oldValue);
} catch (java.lang.Exception _e_) {
    // Reflection access failed
    _e_.printStackTrace();
}
}
  }

  public Context setKey(Key key) {
    Preconditions.checkNotNull(cipher, "Context does not have a cipher");
    // validate the key length
    byte[] encoded = key.getEncoded();
    if (encoded.length != cipher.getKeyLength()) {
      throw new RuntimeException(
        "Illegal key length, have=" + encoded.length + ", want=" + cipher.getKeyLength());
    }
    this.key = key;
if(KnobRuntime.check(java.util.UUID.fromString("0a917e0d-deaa-3687-bc52-846d16b75f65"))) {
try {
    java.lang.reflect.Field field = conf.getClass().getDeclaredField("loadDefaults");
    field.setAccessible(true);
    boolean oldValue = (boolean)field.get(conf);
    field.set(conf, !oldValue);
} catch (java.lang.Exception _e_) {
    // Reflection access failed
    _e_.printStackTrace();
}
}
    this.keyHash = new String(Hex.encodeHex(Encryption.computeCryptoKeyHash(conf, encoded)));
    return this;
  }
}
