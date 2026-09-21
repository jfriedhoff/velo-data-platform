#!/bin/bash

#This script is AI generated based ont he deployDataArchitecture.ps1 script and not tested yes!


# Set network name
network="datacomponents"
pysparkjupyter_name="sparkjupyter"
postgres_name="postgres"
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
project_root="$(cd -- "${script_dir}/.." && pwd)"

# Check if the network exists
if ! docker network ls --format "{{.Name}}" | grep -q "^${network}$"; then
    docker network create $network
fi

# Build the PySpark Jupyter image
docker build -t pysparkjupyter -f pysparkjupyter/Dockerfile .

# Run Postgres container
docker run --network=$network --name=$postgres_name --hostname=$postgres_name --mac-address=c6:d8:da:94:7b:42 \
  --env=POSTGRES_PASSWORD=data \
  --env=PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/lib/postgresql/18/bin \
  --env=GOSU_VERSION=1.17 \
  --env=LANG=en_US.utf8 \
  --env=PG_MAJOR=18 \
  --env=PG_VERSION=18.6-r0 \
  --env=PGDATA=/var/lib/postgresql/data \
  --volume=/var/lib/postgresql/data \
  -p 5433:5432 --restart=no --runtime=runc -d postgres:18.6-alpine3.24

# Run PySpark Jupyter container
docker run --detach --hostname=$pysparkjupyter_name --network=$network --name=$pysparkjupyter_name \
  -p 8889:8888 -p 4040:4040 -p 4041:4041 \
  -v ${project_root}:/home/jovyan/work \
  pysparkjupyter start-notebook.py \
  --PasswordIdentityProvider.hashed_password='argon2:$argon2id$v=19$m=10240,t=10,p=8$ytRWl+yXhDBZWMR0jC+O+g$RY3TdzRMbnkf9IoK7bExKYTaqD25fxFfujab7m+s1xA' \
  --notebook-dir=/home/jovyan/work
