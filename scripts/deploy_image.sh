#!/usr/bin/env bash
# Points an existing ECS task-definition family at a new image.
#
# Terraform owns the shape of the task definition (cpu, memory, roles, secrets,
# log configuration); a deploy only changes the image. Reading the live
# definition and re-registering it with a new image keeps those two
# responsibilities apart, so a deploy can never quietly undo an infrastructure
# change -- and Airflow, which runs the family's latest ACTIVE revision, picks
# the new image up without being redeployed itself.
set -euo pipefail

FAMILY="${1:?usage: deploy_image.sh <task-definition-family> <container-name> <image>}"
CONTAINER="${2:?a container name is required}"
IMAGE="${3:?an image reference is required}"

echo "Reading the live definition of ${FAMILY}..."
current=$(aws ecs describe-task-definition --task-definition "$FAMILY" --query taskDefinition)

if ! jq -e --arg name "$CONTAINER" 'any(.containerDefinitions[]; .name == $name)' <<<"$current" >/dev/null; then
  echo "Container ${CONTAINER} is not in ${FAMILY}. Containers present:" >&2
  jq -r '.containerDefinitions[].name' <<<"$current" >&2
  exit 1
fi

next=$(jq \
  --arg name "$CONTAINER" \
  --arg image "$IMAGE" \
  '
    .containerDefinitions = (
      .containerDefinitions
      | map(if .name == $name then .image = $image else . end)
    )
    # Fields the API returns but will not accept back.
    | del(
        .taskDefinitionArn, .revision, .status, .requiresAttributes,
        .compatibilities, .registeredAt, .registeredBy, .deregisteredAt
      )
  ' <<<"$current")

revision=$(aws ecs register-task-definition \
  --cli-input-json "$next" \
  --query 'taskDefinition.revision' \
  --output text)

echo "Registered ${FAMILY}:${revision} with ${CONTAINER} -> ${IMAGE}"
echo "task_definition_arn=${FAMILY}:${revision}" >> "${GITHUB_OUTPUT:-/dev/null}"
