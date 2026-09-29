#!/bin/bash

#This script is AI generated based ont he deployDataArchitecture.ps1 script and not tested yes!
#Updated and tested by Jonas Friedhoff 22/09/2026

# Set network name
network="datacomponents"
pysparkjupyter_name="sparkjupyter" bf
postgres_name="postgres"
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$script_dir"
project_root="$(cd -- "${script_dir}/.." && pwd)"

# Check if the network exists
if ! docker network ls --format "{{.Name}}" | grep -q "^${network}$"; then
    docker network create $network
fi

# Build the PySpark Jupyter image
docker build -t pysparkjupyter -f pysparkjupyter/Dockerfile .

# Run Postgres container
docker run --network=$network --name=$postgres_name --hostname=$postgres_name \
  --env=POSTGRES_PASSWORD=data \
  --env=PGDATA=/var/lib/postgresql/data \
  --volume=/var/lib/postgresql/data \
  -p 5433:5432 -d postgres:18.6-alpine3.24

# Run PySpark Jupyter container
docker run --detach --hostname=$pysparkjupyter_name --network=$network --name=$pysparkjupyter_name \
  -p 8889:8888 -p 4040:4040 -p 4041:4041 \
  -e PYTHONPATH=/home/jovyan/work \
  -v "${project_root}":/home/jovyan/work \
  pysparkjupyter start-notebook.py \
  --PasswordIdentityProvider.hashed_password='argon2:$argon2id$v=19$m=10240,t=10,p=8$ytRWl+yXhDBZWMR0jC+O+g$RY3TdzRMbnkf9IoK7bExKYTaqD25fxFfujab7m+s1xA' \
  --notebook-dir=/home/jovyan/work