#!/usr/bin/env bash
# Points an existing ECS task-definition family at a new image.
#
# Reads the live definition and registers it again with the new image. Everything
# else in it belongs to Terraform, which reads the deployed tag from Parameter
# Store (the workflow saves it) and so keeps this image on its next apply.
# Airflow runs the family's latest ACTIVE revision, so a pipeline deploy needs
# no Airflow redeploy.
set -euo pipefail

FAMILY="${1:?usage: deploy_image.sh <task-definition-family> <container-name[,container-name...]> <image>}"
# One or more containers, comma-separated: Airflow's core task runs the
# scheduler, DAG processor and triggerer as three containers of one image.
CONTAINERS="${2:?at least one container name is required}"
IMAGE="${3:?an image reference is required}"

echo "Reading the live definition of ${FAMILY}..."
# With its tags, which AWS returns separately: a revision registered without them
# would show up as a change in the next Terraform plan.
current=$(aws ecs describe-task-definition --task-definition "$FAMILY" --include TAGS \
  | jq '.taskDefinition + (if (.tags // []) == [] then {} else {tags} end)')

names=$(jq -nc --arg csv "$CONTAINERS" '$csv | split(",")')
if ! jq -e --argjson names "$names" \
    '[.containerDefinitions[].name] as $present | $names | all(. as $n | $present | index($n))' \
    <<<"$current" >/dev/null; then
  echo "Not every container in ${CONTAINERS} is in ${FAMILY}. Containers present:" >&2
  jq -r '.containerDefinitions[].name' <<<"$current" >&2
  exit 1
fi

next=$(jq \
  --argjson names "$names" \
  --arg image "$IMAGE" \
  '
    .containerDefinitions = (
      .containerDefinitions
      | map(if (.name as $n | $names | index($n)) then .image = $image else . end)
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

echo "Registered ${FAMILY}:${revision} with ${CONTAINERS} -> ${IMAGE}"
echo "task_definition_arn=${FAMILY}:${revision}" >> "${GITHUB_OUTPUT:-/dev/null}"
