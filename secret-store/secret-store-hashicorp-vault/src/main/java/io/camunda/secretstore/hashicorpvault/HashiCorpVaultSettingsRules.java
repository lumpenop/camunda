/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.secretstore.hashicorpvault;

import io.camunda.secretstore.hashicorpvault.HashiCorpVaultStoreConfig.AuthMethod;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.Locale;
import org.jspecify.annotations.Nullable;

/**
 * The rules a {@link HashiCorpVaultStoreConfig} must follow, checked once when it is built.
 *
 * <p>Each message names the setting by its property name (for example {@code kv-version}), so the
 * caller that binds the configuration only has to prefix the property path. A message never repeats
 * a text value: a value pasted into the wrong setting may be a credential.
 */
final class HashiCorpVaultSettingsRules {

  /**
   * Longest call timeout accepted. The background resolution calls the store from an IO-bound actor
   * thread shared with every partition's exporter, so one longer call stalls exporting broker-wide
   * for that long.
   */
  static final Duration MAX_CALL_TIMEOUT = Duration.ofSeconds(60);

  private HashiCorpVaultSettingsRules() {}

  /**
   * Requires an absolute {@code https} URL with a host, or {@code http} when {@code allowInsecure}
   * is set. A path is allowed, for a server behind a reverse proxy; user info is not, since it
   * would put a credential in the configuration, and neither is a query or a fragment, which the
   * client would drop or misplace.
   */
  static void address(final @Nullable String address, final boolean allowInsecure) {
    if (address == null || address.isBlank()) {
      throw new IllegalArgumentException("address must be set");
    }
    final URI uri;
    try {
      uri = new URI(address);
    } catch (final URISyntaxException e) {
      // the cause is dropped: its message repeats the value
      throw new IllegalArgumentException("address must be an absolute URL");
    }
    if (uri.getScheme() == null || uri.getHost() == null) {
      throw new IllegalArgumentException("address must be an absolute URL with a host");
    }
    final var scheme = uri.getScheme();
    if (!"https".equalsIgnoreCase(scheme)) {
      if (!"http".equalsIgnoreCase(scheme)) {
        throw new IllegalArgumentException("address must use https");
      }
      if (!allowInsecure) {
        throw new IllegalArgumentException(
            "address must use https; plain http is only accepted with allow-insecure");
      }
    }
    if (uri.getRawUserInfo() != null) {
      throw new IllegalArgumentException(
          "address must not contain user info; credentials come only from a file or an"
              + " environment variable");
    }
    if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
      throw new IllegalArgumentException("address must not contain a query or a fragment");
    }
  }

  static void kvVersion(final int kvVersion) {
    if (kvVersion != 1 && kvVersion != 2) {
      throw new IllegalArgumentException("kv-version must be 1 or 2, but was " + kvVersion);
    }
  }

  /**
   * Requires a path relative to its mount or to Vault's API root that cannot reach anywhere else:
   * no leading {@code /}, no empty, {@code .} or {@code ..} segment, and no {@code ?} or {@code #},
   * which would end the path in the URL. A trailing {@code /} is an empty last segment, so it is
   * only accepted where {@code allowTrailingSlash} says so.
   */
  static void path(
      final String setting, final @Nullable String path, final boolean allowTrailingSlash) {
    if (path == null || path.isBlank()) {
      throw new IllegalArgumentException(setting + " must be set");
    }
    if (path.indexOf('?') >= 0 || path.indexOf('#') >= 0) {
      throw new IllegalArgumentException(setting + " must not contain '?' or '#'");
    }
    if (path.startsWith("/")) {
      throw new IllegalArgumentException(setting + " must not start with '/'");
    }
    final var segments =
        allowTrailingSlash && path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
    for (final var segment : segments.split("/", -1)) {
      if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
        throw new IllegalArgumentException(
            setting
                + " must not contain empty, '.' or '..' segments"
                + (allowTrailingSlash ? "" : " or end with '/'"));
      }
    }
  }

  /** Requires an optional setting to hold a value when it is set. */
  static void optionalNotBlank(final String setting, final @Nullable String value) {
    if (value != null && value.isBlank()) {
      throw new IllegalArgumentException(setting + " must not be blank when set");
    }
  }

  static void notBlank(final String setting, final @Nullable String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(setting + " must be set");
    }
  }

  /**
   * Requires what the sign-in method needs: a role and exactly one secret id source for AppRole, a
   * role for Kubernetes, and exactly one token source for token sign-in. A file or environment
   * variable name that is set must not be blank, so that a blank one is never mistaken for the one
   * that is not set. A credential source of another method is refused rather than ignored: a
   * physical tenant inherits every setting it does not override, so a tenant that switches method
   * would otherwise keep a source it believes unused. {@code role} is not a credential, and {@code
   * jwt-path} always holds a default, so neither is refused for another method.
   */
  static void signIn(
      final @Nullable AuthMethod authMethod,
      final @Nullable String role,
      final @Nullable String secretIdFile,
      final @Nullable String secretIdEnv,
      final @Nullable String jwtPath,
      final @Nullable String tokenFile,
      final @Nullable String tokenEnv) {
    if (authMethod == null) {
      throw new IllegalArgumentException("auth-method must be set (kubernetes, approle or token)");
    }
    optionalNotBlank("secret-id-file", secretIdFile);
    optionalNotBlank("secret-id-env", secretIdEnv);
    optionalNotBlank("token-file", tokenFile);
    optionalNotBlank("token-env", tokenEnv);
    notBlank("jwt-path", jwtPath);
    switch (authMethod) {
      case APPROLE -> {
        notBlank("role", role);
        exactlyOne("secret-id-file", secretIdFile, "secret-id-env", secretIdEnv, authMethod);
        unused("token-file", tokenFile, authMethod);
        unused("token-env", tokenEnv, authMethod);
      }
      case KUBERNETES -> {
        notBlank("role", role);
        unused("secret-id-file", secretIdFile, authMethod);
        unused("secret-id-env", secretIdEnv, authMethod);
        unused("token-file", tokenFile, authMethod);
        unused("token-env", tokenEnv, authMethod);
      }
      case TOKEN -> {
        exactlyOne("token-file", tokenFile, "token-env", tokenEnv, authMethod);
        unused("secret-id-file", secretIdFile, authMethod);
        unused("secret-id-env", secretIdEnv, authMethod);
      }
      default -> throw new IllegalStateException("Unexpected auth method " + authMethod);
    }
  }

  /**
   * Requires a positive timeout of at most {@link #MAX_CALL_TIMEOUT}: zero or a negative value
   * would disable the client's timeouts, and a longer one would hold the caller's thread that long.
   */
  static void callTimeout(final @Nullable Duration callTimeout) {
    if (callTimeout == null || !callTimeout.isPositive()) {
      throw new IllegalArgumentException("call-timeout must be positive, but was " + callTimeout);
    }
    if (callTimeout.compareTo(MAX_CALL_TIMEOUT) > 0) {
      throw new IllegalArgumentException(
          "call-timeout must be at most " + MAX_CALL_TIMEOUT + ", but was " + callTimeout);
    }
  }

  /**
   * Requires that the namespace, when set, holds a value and neither starts nor ends with {@code
   * /}: Vault strips both, so {@code team-a}, {@code /team-a} and {@code team-a/} are one
   * namespace. Only one spelling is accepted, so stores in the same namespace are recognized as
   * such.
   */
  static void namespace(final @Nullable String namespace) {
    optionalNotBlank("namespace", namespace);
    if (namespace != null && (namespace.startsWith("/") || namespace.endsWith("/"))) {
      throw new IllegalArgumentException("namespace must not start or end with '/'");
    }
  }

  private static void unused(
      final String setting, final @Nullable String value, final AuthMethod authMethod) {
    if (value != null) {
      throw new IllegalArgumentException(
          setting + " is not used by auth-method " + name(authMethod) + "; remove it");
    }
  }

  private static String name(final AuthMethod authMethod) {
    return authMethod.name().toLowerCase(Locale.ROOT);
  }

  private static void exactlyOne(
      final String first,
      final @Nullable String firstValue,
      final String second,
      final @Nullable String secondValue,
      final AuthMethod authMethod) {
    if ((firstValue == null) == (secondValue == null)) {
      throw new IllegalArgumentException(
          "exactly one of "
              + first
              + " or "
              + second
              + " must be set for auth-method "
              + name(authMethod));
    }
  }
}
