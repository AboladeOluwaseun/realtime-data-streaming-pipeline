#!/bin/bash
set -e

# Install requirements if they exist
if [ -f "/opt/airflow/requirements.txt" ]; then
  $(command python) pip install --upgrade pip
  $(command -v pip) install --no-cache-dir -r requirements.txt
fi

# Only initialize DB and create user if we're running the webserver
if [ "$1" = "webserver" ]; then
  # Wait for postgres to be ready
  echo "Waiting for postgres..."
  sleep 5
  
  # Initialize the database if needed
  if [ ! -f "/opt/airflow/airflow.db" ]; then
    airflow db init && \
    airflow users create \
      --username admin \
      --firstname admin \
      --lastname admin \
      --role Admin \
      --email admin@example.com \
      --password admin
  fi
  
  # Always run db upgrade
  $(command -v airflow) db upgrade
fi

# Execute the command passed to the script (webserver or scheduler)
exec airflow "$@"

# #!/bin/bash
# set -e

# if [ -e "/opt/airflow/requirements.txt" ]; then
#   $(command python) pip install --upgrade pip
#   $(command -v pip) install --user -r requirements.txt
# fi

# if [ ! -f "/opt/airflow/airflow.db" ]; then
#   airflow db init && \
#   airflow users create \
#     --username admin \
#     --firstname admin \
#     --lastname admin \
#     --role Admin \
#     --email admin@example.com \
#     --password admin
# fi

# $(command -v airflow) db upgrade

# exec airflow webserver

