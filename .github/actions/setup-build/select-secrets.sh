#!/usr/bin/env bash
set -euo pipefail

if [[ "$DOCKERHUB" == true && "$DOCKERHUB_READONLY" == true ]]; then
  echo "Only one of dockerhub and dockerhub-readonly can be enabled." >&2
  exit 1
fi

requests=()
if [[ "$CAMUNDA_NEXUS" == true ]]; then
  if [[ "$C8RUN_NEXUS" == true ]]; then
    requests+=("secret/data/products/smx/ci/nexus-c8run USER | ci-account-username;"
               "secret/data/products/smx/ci/nexus-c8run PASSWORD | ci-account-password;")
  else
    requests+=("secret/data/github.com/organizations/camunda NEXUS_USR | ci-account-username;"
               "secret/data/github.com/organizations/camunda NEXUS_PSW | ci-account-password;")
  fi
fi

if [[ "$DOCKERHUB" == true || "$DOCKERHUB_READONLY" == true ]]; then
  workflow=${WORKFLOW_REF%%@*}
  case "${workflow##*/}" in
    operate-*.yml|operate-*.yaml) path=secret/data/products/operate/ci/github-actions ;;
    optimize-*.yml|optimize-*.yaml) path=secret/data/products/optimize/ci/camunda-optimize ;;
    zeebe-*.yml|zeebe-*.yaml) path=secret/data/products/zeebe/ci/zeebe ;;
    *) path=secret/data/products/camunda/ci/github-actions ;;
  esac
  key=REGISTRY_HUB_DOCKER_COM_PSW
  if [[ "$DOCKERHUB_READONLY" == true ]]; then
    key+=_READ_ONLY
  fi
  requests+=("$path $key | dockerhub-token;" "$path REGISTRY_HUB_DOCKER_COM_USR | dockerhub-username;")
fi
if [[ "$MINIMUS" == true ]]; then
  requests+=("secret/data/products/camunda/ci/github-actions REGISTRY_MINIMUS_PSW | minimus-token;")
fi
if [[ "$HARBOR" == true ]]; then
  requests+=("secret/data/products/camunda/ci/harbor username | harbor-username;"
             "secret/data/products/camunda/ci/harbor password | harbor-password;")
fi
if [[ "$ARTIFACTORY_PUBLISH" == true ]]; then
  requests+=("secret/data/products/camunda/ci/artifactory USER | artifactory-publish-username;"
             "secret/data/products/camunda/ci/artifactory TOKEN | artifactory-publish-token;")
fi
if [[ "$GRADLE" == true ]]; then
  requests+=("secret/data/products/camunda/ci/github-actions GRADLE_ENCRYPTION_KEY | gradle-encryption-key;")
fi

printf 'requests=%s\n' "${requests[*]-}"
