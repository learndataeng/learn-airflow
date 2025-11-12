from typing import Tuple

import requests
from airflow.hooks.base import BaseHook
from requests import Session
from requests.auth import HTTPBasicAuth


class AirflowApiHook(BaseHook):
    """
    Hook to interact with the Airflow REST API.
    :param conn_id: The connection ID for the Airflow instance.
    --- conn structure ---
    ConnectionType: HTTP
    Schema: http
    Host: <airflow-host> (docker: container name, localhost: localhost)
    Login: airflow username
    Password: airflow password
    Port: <airflow-port> (default: 8080)
    """


    def __init__(self, conn_id):
        super().__init__()
        self._conn_id = conn_id
        self._base_url = None
        self._session = None

    def get_conn(self) -> Tuple[Session, str]:

        if self._session is None:
            config = self.get_connection(self._conn_id)
            session = requests.Session()
            host = config.host
            port = config.port
            base_url = f'http://{host}:{port}'
            if config.login:
                session.auth = HTTPBasicAuth(config.login, config.password)

            self._session = session
            self._base_url = base_url

        return self._session, self._base_url

    def get_dags(self, only_active: bool = True, is_unpaused: bool = True):
        """
        Fetches the list of DAGs from the Airflow API.
        :param only_active: fetch only active DAGs if True.
        :param is_unpaused: fetch only unpaused DAGs if True.
        :return: JSON response containing the list of DAGs.
        """
        session, base_url = self.get_conn()
        url = f"{base_url}/api/v1/dags"
        params = {"only_active": str(only_active).lower()}
        response = session.get(url, params=params)
        response.raise_for_status()

        if is_unpaused:
            dags = response.json()
            filtered_dags = [dag for dag in dags['dags'] if not dag['is_paused']]
            dags['dags'] = filtered_dags
            return dags

        return response.json()