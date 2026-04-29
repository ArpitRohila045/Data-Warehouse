# to execute the postgres container
--  docker exec -it <container_name> psql -U <username> -d <database_name>
    In our case:
    docker exec -it finvault-postgres psql -U finvault -d finvault_dwh

# to check the logs
    docker logs -f finvault-airflow

# to exec the airflow container in bash
    docker exec -it finvault-airflow /bin/bash

    -- execute the pipeline manually

    airflow tasks test <dag_id> <task_id> <execution_date>