/*
 * The Alluxio Open Foundation licenses this work under the Apache License, version 2.0
 * (the "License"). You may not use this work except in compliance with the License, which is
 * available at www.apache.org/licenses/LICENSE-2.0
 *
 * This software is distributed on an "AS IS" basis, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied, as more fully set forth in the License.
 *
 * See the NOTICE file distributed with this work for information regarding copyright ownership.
 */

package alluxio.proxy.s3.signature;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import alluxio.proxy.s3.S3Exception;
import alluxio.proxy.s3.auth.Authenticator;
import alluxio.proxy.s3.auth.AwsAuthInfo;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

public class TestAWSV4Authenticator {

  public static class DummyAWSAuthenticator implements Authenticator {

    @Override
    public boolean isAuthenticated(AwsAuthInfo authInfo) throws S3Exception {
      return AuthorizationV4Validator.validateRequest(
              authInfo.getStringTosSign(),
              authInfo.getSignature(),
              getSecret()
        );
    }

    private String getSecret() {
      return "testpassword";
    }
  }

  @Test
  public void testAuthenticator() throws Exception {
    String stringToSign = "AWS4-HMAC-SHA256\n"
            + "20220316T083426Z\n"
            + "20220316/us-east-1/s3/aws4_request\n"
            + "3b88db84484342519cb20c2722553a0f1b15402dbe69acaad78da8f825ace20f";
    String signature = "e21cc9301f70ff9ffe7ff0e940221da9bf1b7a2d4a586696aed3c7437254eb9f";
    String accessKeyId = "testuser";

    AwsAuthInfo authInfo = new AwsAuthInfo(accessKeyId, stringToSign, signature);
    DummyAWSAuthenticator authenticator = new DummyAWSAuthenticator();
    assertTrue(authenticator.isAuthenticated(authInfo));
  }

  @Test
  public void testSigningKeyNotLogged() throws Exception {
    String stringToSign = "AWS4-HMAC-SHA256\n"
            + "20220316T083426Z\n"
            + "20220316/us-east-1/s3/aws4_request\n"
            + "3b88db84484342519cb20c2722553a0f1b15402dbe69acaad78da8f825ace20f";
    String signature = "e21cc9301f70ff9ffe7ff0e940221da9bf1b7a2d4a586696aed3c7437254eb9f";
    String signingKeyHex = deriveSigningKeyHex("testpassword", "20220316", "us-east-1", "s3");

    List<String> messages = new ArrayList<>();
    AbstractAppender appender = new AbstractAppender("capture", null, null, true, null) {
      @Override
      public void append(LogEvent event) {
        messages.add(event.getMessage().getFormattedMessage());
      }
    };
    appender.start();
    LoggerContext context = (LoggerContext) LogManager.getContext(false);
    Configuration config = context.getConfiguration();
    Logger logger = context.getLogger(AuthorizationV4Validator.class.getName());
    LoggerConfig loggerConfig = config.getLoggerConfig(logger.getName());
    Level originalLevel = loggerConfig.getLevel();
    loggerConfig.setLevel(Level.ALL);
    loggerConfig.addAppender(appender, Level.ALL, null);
    context.updateLoggers();
    try {
      assertTrue(AuthorizationV4Validator.validateRequest(
              stringToSign, signature, "testpassword"));
    } finally {
      loggerConfig.removeAppender("capture");
      loggerConfig.setLevel(originalLevel);
      context.updateLoggers();
      appender.stop();
    }
    for (String message : messages) {
      assertFalse("derived signing key must not be written to the log",
              message.contains(signingKeyHex));
    }
  }

  private static String deriveSigningKeyHex(String secret, String date, String region,
                                            String service) throws Exception {
    byte[] kDate = hmac(("AWS4" + secret).getBytes(StandardCharsets.UTF_8), date);
    byte[] kRegion = hmac(kDate, region);
    byte[] kService = hmac(kRegion, service);
    byte[] kSigning = hmac(kService, "aws4_request");
    StringBuilder hex = new StringBuilder();
    for (byte b : kSigning) {
      hex.append(String.format("%02x", b));
    }
    return hex.toString();
  }

  private static byte[] hmac(byte[] key, String msg) throws Exception {
    Mac mac = Mac.getInstance("HmacSHA256");
    mac.init(new SecretKeySpec(key, "HmacSHA256"));
    return mac.doFinal(msg.getBytes(StandardCharsets.UTF_8));
  }
}
