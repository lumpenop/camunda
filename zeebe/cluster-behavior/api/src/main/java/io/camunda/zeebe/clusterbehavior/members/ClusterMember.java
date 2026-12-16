/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.clusterbehavior.members;

import io.camunda.zeebe.clusterbehavior.ClusterBehavior;
import java.util.Optional;

/**
 * A live member of the cluster, as {@link ClusterMembers#snapshot()} gives it. The role and the
 * supported set are known independently of each other.
 *
 * @param id the member ID, as the cluster configuration names a broker, for example {@code "0"}
 * @param role what the member says it is; {@link MemberRole#UNKNOWN} when it doesn't say, or when
 *     this binary doesn't know the role or can't read the value
 * @param supported the capabilities that the member's binary supports; empty when the member
 *     doesn't give them, or when this binary can't read the value
 */
public record ClusterMember(String id, MemberRole role, Optional<ClusterBehavior> supported) {}
